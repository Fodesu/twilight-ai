package localapp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/felinics/twilight/agentcore/jsonstable"
	"github.com/felinics/twilight/agentcore/testutil/local"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/effect"
	"github.com/felinics/twilight/agentcore/turn/loop"
	"github.com/felinics/twilight/sdk"
	"github.com/google/jsonschema-go/jsonschema"
)

const outputLimit = 32 * 1024

type workspaceTools struct {
	root    *os.Root
	path    string
	outputs string
	editMu  sync.Mutex
}
type codingTool struct {
	host        *workspaceTools
	name        string
	description string
	schema      string
	approval    bool
}

func newTools(workspace, outputs string) (*workspaceTools, []local.ExecutableTool, error) {
	path, err := filepath.Abs(workspace)
	if err != nil {
		return nil, nil, err
	}
	path, err = filepath.EvalSymlinks(path)
	if err != nil {
		return nil, nil, err
	}
	root, err := os.OpenRoot(path)
	if err != nil {
		return nil, nil, err
	}
	if err := os.MkdirAll(outputs, 0700); err != nil {
		root.Close()
		return nil, nil, err
	}
	host := &workspaceTools{root: root, path: path, outputs: outputs}
	definitions := []codingTool{
		{name: "read_file", description: "Read UTF-8 text with numbered lines. Use offset (1-based) and limit to page. Paths are relative to the workspace.", schema: `{"type":"object","properties":{"path":{"type":"string"},"offset":{"type":"integer","minimum":1},"limit":{"type":"integer","minimum":1,"maximum":500}},"required":["path"],"additionalProperties":false}`},
		{name: "list_files", description: "List a workspace directory. Start here to discover files before reading.", schema: `{"type":"object","properties":{"path":{"type":"string"}},"additionalProperties":false}`},
		{name: "ast_search", description: "Search syntax trees with ast-grep. Supply a structural pattern, language (rust, go, etc.) and workspace-relative path.", schema: `{"type":"object","properties":{"pattern":{"type":"string"},"lang":{"type":"string"},"path":{"type":"string"}},"required":["pattern","lang"],"additionalProperties":false}`},
		{name: "search_text", description: "Search workspace text with ripgrep. Supply a regex pattern and optional path. Results include line numbers and are bounded.", schema: `{"type":"object","properties":{"pattern":{"type":"string"},"path":{"type":"string"}},"required":["pattern"],"additionalProperties":false}`},
		{name: "read_output", description: "Page a saved command output by outputId and byte offset. At most 32 KiB per page.", schema: `{"type":"object","properties":{"outputId":{"type":"string"},"offset":{"type":"integer","minimum":0}},"required":["outputId"],"additionalProperties":false}`},
		{name: "edit_file", description: "Replace exactly one occurrence of old text with new text. Empty old creates a new file. Requires approval. Re-read after a conflict.", schema: `{"type":"object","properties":{"path":{"type":"string"},"old":{"type":"string"},"new":{"type":"string"}},"required":["path","old","new"],"additionalProperties":false}`, approval: true},
		{name: "shell", description: "Run a shell command in the workspace with a 120 second timeout. Requires approval. Output is bounded and an outputId for read_output is returned when truncated.", schema: `{"type":"object","properties":{"command":{"type":"string"}},"required":["command"],"additionalProperties":false}`, approval: true},
	}
	tools := make([]local.ExecutableTool, 0, len(definitions))
	for i := range definitions {
		definitions[i].host = host
		tools = append(tools, &definitions[i])
	}
	return host, tools, nil
}
func (t *codingTool) Ref() turn.ToolRef { return turn.ToolRef("local/" + t.name + "/v1") }
func (t *codingTool) Definition() sdk.ToolDefinition {
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(t.schema), &schema); err != nil {
		panic(err)
	}
	return sdk.ToolDefinition{Name: t.name, Description: t.description, Parameters: &schema}
}
func (t *codingTool) ResponsePolicy() turn.ResponsePolicy {
	if t.approval {
		return turn.ApprovalRequired
	}
	return turn.DirectExecution
}
func (t *codingTool) Replay() turn.ReplayPolicy {
	if t.approval {
		return turn.ReplayForbidden
	}
	return turn.ReplayAllowed
}
func (t *codingTool) Placement() turn.ToolPlacement { return turn.PlacementWorkspace }
func (t *codingTool) ValidateArguments(args turn.CanonicalJSON) error {
	var value any
	if err := args.Decode(&value); err != nil {
		return err
	}
	resolved, err := t.Definition().Parameters.Resolve(nil)
	if err != nil {
		return err
	}
	return resolved.Validate(value)
}
func (t *codingTool) Execute(ctx context.Context, req local.ToolExecutionRequest) local.ToolExecutionOutcome {
	if req.Target == nil || req.Target.Kind != "local-workspace" || req.Target.ID != t.host.path {
		return toolFailure(errors.New("workspace target changed"))
	}
	var args struct {
		Path     string `json:"path"`
		Offset   int    `json:"offset"`
		Limit    int    `json:"limit"`
		Pattern  string `json:"pattern"`
		Lang     string `json:"lang"`
		Old      string `json:"old"`
		New      string `json:"new"`
		Command  string `json:"command"`
		OutputID string `json:"outputId"`
	}
	if err := req.Arguments.Decode(&args); err != nil {
		return toolFailure(err)
	}
	path := args.Path
	if path == "" {
		path = "."
	}
	var value any
	var err error
	switch t.name {
	case "read_file":
		value, err = t.host.read(path, args.Offset, args.Limit)
	case "read_output":
		value, err = t.host.readOutput(args.OutputID, args.Offset)
	case "list_files":
		var file *os.File
		file, err = t.host.root.Open(path)
		if err == nil {
			var entries []os.DirEntry
			entries, err = file.ReadDir(501)
			file.Close()
			if errors.Is(err, io.EOF) {
				err = nil
			}
			names := make([]string, 0, len(entries))
			for _, e := range entries[:min(len(entries), 500)] {
				name := e.Name()
				if e.IsDir() {
					name += "/"
				}
				names = append(names, name)
			}
			sort.Strings(names)
			value = map[string]any{"entries": names, "truncated": len(entries) > 500}
		}
	case "search_text":
		if !filepath.IsLocal(path) {
			err = errors.New("search path must stay in workspace")
		} else {
			_, err = t.host.root.Stat(path)
		}
		if err == nil {
			value, err = t.host.command(ctx, "rg", []string{"--line-number", "--color=never", "--max-count=100", "-e", args.Pattern, "--", path})
		}
	case "ast_search":
		_, err = t.host.root.Stat(path)
		if err == nil && !filepath.IsLocal(path) {
			err = errors.New("search path must stay in the workspace")
		}
		if err == nil {
			value, err = t.host.command(ctx, "ast-grep", []string{"run", "--pattern", args.Pattern, "--lang", args.Lang, "--json=stream", "--", path})
		}
	case "shell":
		value, err = t.host.command(ctx, "/bin/sh", []string{"-c", args.Command})
	case "edit_file":
		value, err = t.host.edit(path, args.Old, args.New)
	default:
		err = errors.New("unknown tool")
	}
	if err != nil {
		return toolFailure(err)
	}
	output, err := jsonstable.FromValue(value)
	if err != nil {
		return toolFailure(err)
	}
	return effect.ToolExecutionSucceeded{Result: turn.ToolExecutionResult{Output: output}}
}
func toolFailure(err error) local.ToolExecutionOutcome {
	class := turn.FailureExecution
	switch {
	case errors.Is(err, os.ErrNotExist):
		class = turn.FailureNotFound
	case errors.Is(err, os.ErrPermission):
		class = turn.FailurePermissionDenied
	case errors.Is(err, context.Canceled):
		class = turn.FailureCancelled
	case errors.Is(err, context.DeadlineExceeded):
		class = turn.FailureTimeout
	case errors.Is(err, os.ErrExist):
		class = turn.FailureConflict
	}
	return effect.ToolExecutionFailed{Failure: turn.ToolFailure{Class: class, Message: err.Error()}, Retry: turn.RetryNever}
}

func (h *workspaceTools) read(path string, offset, limit int) (any, error) {
	if offset < 1 {
		offset = 1
	}
	if limit < 1 {
		limit = 200
	}
	limit = min(limit, 500)
	f, err := h.root.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	reader := bufio.NewScanner(f)
	reader.Buffer(make([]byte, 4096), 1024*1024)
	var text strings.Builder
	line := 0
	more := false
	for reader.Scan() {
		line++
		if line < offset {
			continue
		}
		if len(reader.Bytes()) > outputLimit-32 {
			return nil, errors.New("line exceeds the read_file page size, use a targeted shell command to inspect this file")
		}
		if line >= offset+limit || text.Len()+len(reader.Bytes())+32 > outputLimit {
			more = true
			break
		}
		if !utf8.Valid(reader.Bytes()) || bytes.IndexByte(reader.Bytes(), 0) >= 0 {
			return nil, errors.New("file is not UTF-8 text")
		}
		fmt.Fprintf(&text, "%d\t%s\n", line, reader.Text())
	}
	if err := reader.Err(); err != nil {
		return nil, err
	}
	next := line + 1
	if more {
		next = line
	}
	return map[string]any{"text": text.String(), "nextOffset": next, "hasMore": more}, nil
}
func (h *workspaceTools) edit(path, old, replacement string) (any, error) {
	h.editMu.Lock()
	defer h.editMu.Unlock()
	if info, err := h.root.Lstat(path); err == nil {
		if !info.Mode().IsRegular() {
			return nil, errors.New("edit_file requires a regular file")
		}
		if info.Size() > 16*1024*1024 {
			return nil, errors.New("file exceeds the 16 MiB editing limit")
		}
	}
	raw, err := h.root.ReadFile(path)
	mode := os.FileMode(0644)
	if err == nil {
		info, statErr := h.root.Stat(path)
		if statErr != nil {
			return nil, statErr
		}
		mode = info.Mode().Perm()
	}
	if old == "" {
		if err == nil {
			return nil, errors.New("file already exists")
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else {
		if err != nil {
			return nil, err
		}
		if strings.Count(string(raw), old) != 1 {
			return nil, errors.New("old text must match exactly once")
		}
		replacement = strings.Replace(string(raw), old, replacement, 1)
	}
	// Create the temporary sibling through os.Root so symlink traversal cannot
	// write outside the workspace. Rename publishes one complete version.
	name := path + ".twilight-" + fmt.Sprint(time.Now().UnixNano())
	f, err := h.root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return nil, err
	}
	defer h.root.Remove(name)
	if _, err = f.WriteString(replacement); err != nil {
		f.Close()
		return nil, err
	}
	if err = f.Sync(); err != nil {
		f.Close()
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	current, readErr := h.root.ReadFile(path)
	if old == "" {
		if !errors.Is(readErr, os.ErrNotExist) {
			return nil, errors.New("file appeared during edit, re-read before retrying")
		}
		// Link publishes the complete file and refuses a concurrently created path.
		err = h.root.Link(name, path)
	} else {
		if readErr != nil || !bytes.Equal(current, raw) {
			return nil, errors.New("file changed during edit, re-read before retrying")
		}
		err = h.root.Rename(name, path)
	}
	if err != nil {
		return nil, err
	}
	parent, err := h.root.Open(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	if err = parent.Sync(); err != nil {
		return nil, err
	}
	return map[string]any{"path": path, "bytes": len(replacement)}, nil
}
func (h *workspaceTools) command(ctx context.Context, program string, args []string) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	output, err := os.CreateTemp(h.outputs, "tool-*.log")
	if err != nil {
		return nil, err
	}
	defer output.Close()
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(output.Name())
		}
	}()
	command := exec.CommandContext(ctx, program, args...)
	command.Dir = h.path
	capture := &boundedOutput{file: output}
	command.Stdout = capture
	command.Stderr = capture
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error { return syscall.Kill(-command.Process.Pid, syscall.SIGKILL) }
	command.WaitDelay = time.Second
	runErr := command.Run()
	code := 0
	if runErr != nil {
		var exit *exec.ExitError
		if !errors.As(runErr, &exit) {
			return nil, runErr
		}
		code = exit.ExitCode()
	}
	if _, err = output.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(output, outputLimit+1))
	if err != nil {
		return nil, err
	}
	truncated := len(raw) > outputLimit
	result := map[string]any{"output": strings.ToValidUTF8(string(raw[:min(len(raw), outputLimit)]), "�"), "exitCode": code, "truncated": truncated}
	if truncated {
		keep = true
		result["outputId"] = filepath.Base(output.Name())
		result["savedBytes"] = capture.written
		result["discardedBytes"] = capture.discarded
	} else {
		os.Remove(output.Name())
	}
	if ctx.Err() != nil {
		result["interrupted"] = ctx.Err().Error()
	}
	return result, nil
}

type workspaceTarget struct{ path string }

func (t workspaceTarget) ResolveTarget(_ context.Context, ec loop.EffectContext) (*turn.TargetRef, error) {
	if ec.Placement != turn.PlacementWorkspace {
		return nil, nil
	}
	return &turn.TargetRef{Kind: "local-workspace", ID: t.path}, nil
}

// The subprocess continues draining after the disk cap, preserving liveness
// for commands which emit more than the retained output budget.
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
func (h *workspaceTools) readOutput(id string, offset int) (any, error) {
	if id != filepath.Base(id) || !strings.HasPrefix(id, "tool-") || !strings.HasSuffix(id, ".log") {
		return nil, errors.New("invalid outputId")
	}
	if offset < 0 {
		return nil, errors.New("offset must be nonnegative")
	}
	f, err := os.Open(filepath.Join(h.outputs, id))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if _, err = f.Seek(int64(offset), io.SeekStart); err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(f, outputLimit+1))
	if err != nil {
		return nil, err
	}
	size := min(len(raw), outputLimit)
	return map[string]any{"output": strings.ToValidUTF8(string(raw[:size]), "�"), "nextOffset": offset + size, "hasMore": len(raw) > outputLimit}, nil
}
