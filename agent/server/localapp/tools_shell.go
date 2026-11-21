package localapp

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/loop"
)

type backgroundShell struct {
	id       string
	session  string
	command  string
	started  time.Time
	ended    time.Time
	exitCode *int
	output   *boundedOutput
	file     *os.File
	process  *os.Process
	done     chan struct{}
}

type backgroundShellCompletion struct {
	ID       string
	Session  string
	Command  string
	Output   string
	ExitCode int
}

func (h *workspaceTools) startBackground(session, script string) (any, error) {
	output, err := os.CreateTemp(h.outputs, "shell-*.log")
	if err != nil {
		return nil, err
	}
	command := exec.Command("/bin/sh", "-c", script)
	command.Dir = h.path
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	capture := &boundedOutput{file: output}
	command.Stdout, command.Stderr = capture, capture
	command.WaitDelay = time.Second
	if err = command.Start(); err != nil {
		output.Close()
		os.Remove(output.Name())
		return nil, err
	}
	id := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(output.Name()), "shell-"), ".log")
	shell := &backgroundShell{id: id, session: session, command: script, started: time.Now(), output: capture, file: output, process: command.Process, done: make(chan struct{})}
	h.shellMu.Lock()
	h.shells[id] = shell
	h.shellMu.Unlock()
	go func() {
		err := command.Wait()
		code := 0
		if err != nil {
			var exit *exec.ExitError
			if errors.As(err, &exit) {
				code = exit.ExitCode()
			} else {
				code = -1
			}
		}
		h.shellMu.Lock()
		shell.ended = time.Now()
		shell.exitCode = &code
		h.shellMu.Unlock()
		if h.onChange != nil {
			h.onChange()
		}
		completion := backgroundShellCompletion{
			ID: id, Session: session, Command: script, Output: h.shellOutput(shell), ExitCode: code,
		}
		_ = output.Close()
		if h.onComplete != nil {
			h.onComplete(completion)
		}
		close(shell.done)
	}()
	if h.onChange != nil {
		h.onChange()
	}
	return map[string]any{"shellId": id, "status": "running"}, nil
}

func (h *workspaceTools) shellOutput(shell *backgroundShell) string {
	shell.output.mu.Lock()
	written := shell.output.written
	shell.output.mu.Unlock()
	start := max(int64(0), written-outputLimit)
	raw := make([]byte, min(int64(outputLimit), written-start))
	n, err := shell.file.ReadAt(raw, start)
	if err != nil && !errors.Is(err, io.EOF) {
		return ""
	}
	return strings.ToValidUTF8(string(raw[:n]), "�")
}

func (h *workspaceTools) backgroundSnapshot(session ...string) []map[string]any {
	h.shellMu.Lock()
	shells := make([]*backgroundShell, 0, len(h.shells))
	for _, shell := range h.shells {
		if len(session) > 0 && shell.session != session[0] {
			continue
		}
		shells = append(shells, shell)
	}
	h.shellMu.Unlock()
	sort.Slice(shells, func(i, j int) bool { return shells[i].started.After(shells[j].started) })
	items := make([]map[string]any, 0, len(shells))
	for _, shell := range shells {
		text := h.shellOutput(shell)
		h.shellMu.Lock()
		ended, code := shell.ended, shell.exitCode
		h.shellMu.Unlock()
		status := "running"
		finished := int64(0)
		endTime := time.Now()
		if !ended.IsZero() {
			status = "exited"
			finished = ended.UnixMilli()
			endTime = ended
		}
		items = append(items, map[string]any{"id": shell.id, "command": shell.command, "status": status, "output": text, "startedAt": shell.started.UnixMilli(), "endedAt": finished, "exitCode": code, "elapsedSeconds": int64(endTime.Sub(shell.started).Seconds())})
	}
	return items
}

func (h *workspaceTools) hasRunningBackgroundShell(session ...string) bool {
	h.shellMu.Lock()
	defer h.shellMu.Unlock()
	for _, shell := range h.shells {
		if len(session) > 0 && shell.session != session[0] {
			continue
		}
		if shell.exitCode == nil {
			return true
		}
	}
	return false
}

func (h *workspaceTools) stopBackground() {
	h.shellMu.Lock()
	shells := make([]*backgroundShell, 0, len(h.shells))
	for _, shell := range h.shells {
		if shell.exitCode == nil {
			shells = append(shells, shell)
		}
	}
	h.shellMu.Unlock()
	for _, shell := range shells {
		_ = syscall.Kill(-shell.process.Pid, syscall.SIGTERM)
	}
	for _, shell := range shells {
		select {
		case <-shell.done:
		case <-time.After(2 * time.Second):
			_ = syscall.Kill(-shell.process.Pid, syscall.SIGKILL)
			<-shell.done
		}
	}
}

type workspaceTarget struct{ path string }

func (t workspaceTarget) ResolveTarget(_ context.Context, ec loop.EffectContext) (*turn.TargetRef, error) {
	if ec.Placement != turn.PlacementWorkspace {
		return nil, nil
	}
	return &turn.TargetRef{Kind: "local-workspace", ID: t.path}, nil
}

// boundedOutput keeps draining subprocess output after the disk cap is reached.
type boundedOutput struct {
	mu        sync.Mutex
	file      *os.File
	written   int64
	discarded int64
}

func (b *boundedOutput) Write(raw []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	kept := min(len(raw), int(8*1024*1024-b.written))
	n, err := b.file.Write(raw[:kept])
	b.written += int64(n)
	b.discarded += int64(len(raw) - kept)
	if err != nil {
		return n, err
	}
	return len(raw), nil
}
