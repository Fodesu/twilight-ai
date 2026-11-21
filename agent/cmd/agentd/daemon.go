package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/felinics/twilight/agent/config"
)

// Control uses a private Unix socket scoped to the configuration file. Shutdown
// targets the daemon holding that socket, avoiding stale PID files and PID reuse.
type daemonPaths struct {
	socket string
	log    string
}

func pathsForDaemon(configPath string) (daemonPaths, error) {
	path, err := filepath.Abs(configPath)
	if err != nil {
		return daemonPaths{}, err
	}
	root, err := config.DefaultDir()
	if err != nil {
		return daemonPaths{}, err
	}
	id := fmt.Sprintf("%x", sha256.Sum256([]byte(path)))[:16]
	return daemonPaths{
		// Keep Unix socket addresses below macOS's 104-byte limit even when
		// the user's configuration directory has a long path.
		socket: filepath.Join("/tmp", fmt.Sprintf("twilight-%d", os.Getuid()), "agentd-"+id+".sock"),
		log:    filepath.Join(root, "log", "agentd-"+id+".log"),
	}, nil
}

func prepareDaemonDirectory(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || !ok || stat.Uid != uint32(os.Getuid()) || info.Mode().Perm() != 0700 {
		return fmt.Errorf("daemon runtime directory must be owned by this user with mode 0700: %s", path)
	}
	return nil
}

type daemonCommand uint8

const (
	daemonForeground daemonCommand = iota
	daemonStart
	daemonStop
	daemonRestart
	daemonInspect
)

func daemonAction(args []string) (daemonCommand, []string) {
	if len(args) > 0 {
		switch args[0] {
		case "start":
			return daemonStart, args[1:]
		case "stop":
			return daemonStop, args[1:]
		case "restart":
			return daemonRestart, args[1:]
		case "status":
			return daemonInspect, args[1:]
		}
	}
	return daemonForeground, args
}

type daemonStatus struct {
	PID int `json:"pid"`
}

func daemonRequest(paths daemonPaths, method, path string) (daemonStatus, error) {
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", paths.socket)
		},
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: time.Second}
	req, err := http.NewRequest(method, "http://daemon"+path, nil)
	if err != nil {
		return daemonStatus{}, err
	}
	res, err := client.Do(req)
	if err != nil {
		return daemonStatus{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return daemonStatus{}, fmt.Errorf("daemon control returned HTTP %d", res.StatusCode)
	}
	var status daemonStatus
	err = json.NewDecoder(io.LimitReader(res.Body, 1024)).Decode(&status)
	return status, err
}

func daemonStopped(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ECONNREFUSED)
}

func manageDaemon(action daemonCommand, configPath string) error {
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected arguments %q", flag.Args())
	}
	paths, err := pathsForDaemon(configPath)
	if err != nil {
		return err
	}
	if err := prepareDaemonDirectory(filepath.Dir(paths.socket)); err != nil {
		return err
	}
	// Serialize lifecycle commands across CLI invocations. The running server
	// holds a separate lifetime lock so foreground starts follow the same rules.
	lock, err := os.OpenFile(paths.socket+".command.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
	status, err := daemonRequest(paths, http.MethodGet, "/status")
	if err != nil && !daemonStopped(err) {
		return fmt.Errorf("inspect daemon control: %w", err)
	}
	// Older foreground binaries predate the control socket. Discover only our
	// user's agentd with the exact config-only invocation used by those builds.
	legacyPID := 0
	if daemonStopped(err) {
		legacyPID, err = findLegacyDaemon(configPath)
		if err != nil {
			return err
		}
		if legacyPID > 0 {
			status.PID = legacyPID
		} else {
			err = os.ErrNotExist
		}
	}
	if action == daemonInspect {
		if legacyPID > 0 {
			fmt.Printf("agentd running (pid %d, legacy)\n", legacyPID)
			return nil
		}
		if err != nil {
			fmt.Println("agentd stopped")
		} else {
			fmt.Printf("agentd running (pid %d)\n", status.PID)
		}
		fmt.Printf("log %s\n", paths.log)
		return nil
	}
	if err == nil && (action == daemonStop || action == daemonRestart) {
		if err := stopRunningDaemon(paths, legacyPID, configPath); err != nil {
			return err
		}
		fmt.Println("agentd stopped")
	}
	if action == daemonStop {
		return nil
	}
	if action == daemonStart && err == nil {
		fmt.Printf("agentd already running (pid %d)\n", status.PID)
		return nil
	}
	return startDaemon(paths)
}

func stopRunningDaemon(paths daemonPaths, legacyPID int, configPath string) error {
	if legacyPID == 0 {
		return stopDaemon(paths)
	}
	pid, err := findLegacyDaemon(configPath)
	if err != nil {
		return err
	}
	if pid != legacyPID {
		return errors.New("legacy daemon changed while preparing shutdown, retry the command")
	}
	process, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	if err := process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		return err
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		pid, err := findLegacyDaemon(configPath)
		if err != nil {
			return err
		}
		if pid == 0 {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("legacy daemon is still shutting down after 20 seconds")
}

func findLegacyDaemon(configPath string) (int, error) {
	path, err := filepath.Abs(configPath)
	if err != nil {
		return 0, err
	}
	output, err := exec.Command("ps", "-axo", "pid=,uid=,args=").Output()
	if err != nil {
		return 0, fmt.Errorf("inspect legacy daemon processes: %w", err)
	}
	var found int
	for line := range strings.SplitSeq(string(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 || fields[1] != strconv.Itoa(os.Getuid()) {
			continue
		}
		command := strings.TrimSpace(strings.TrimSpace(line)[len(fields[0]):])
		command = strings.TrimSpace(command[len(fields[1]):])
		binary, ok := strings.CutSuffix(command, " --config "+path)
		if !ok || (filepath.Base(binary) != "agentd" && filepath.Base(binary) != "twilight-agentd") {
			continue
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil || pid == os.Getpid() {
			continue
		}
		if found != 0 {
			return 0, errors.New("multiple legacy daemons use this configuration")
		}
		found = pid
	}
	return found, nil
}

func stopDaemon(paths daemonPaths) error {
	if _, err := daemonRequest(paths, http.MethodPost, "/shutdown"); err != nil {
		return fmt.Errorf("request shutdown: %w", err)
	}
	lock, err := os.OpenFile(paths.socket+".lock", os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		_, err := daemonRequest(paths, http.MethodGet, "/status")
		if daemonStopped(err) {
			if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err == nil {
				return nil
			} else if !errors.Is(err, syscall.EWOULDBLOCK) {
				return err
			}
		} else if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, syscall.ECONNRESET) {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
	return errors.New("daemon is still shutting down after 20 seconds")
}

func startDaemon(paths daemonPaths) error {
	if err := os.MkdirAll(filepath.Dir(paths.log), 0700); err != nil {
		return err
	}
	log, err := os.OpenFile(paths.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	executable, err := os.Executable()
	if err != nil {
		return err
	}
	// Forward explicit server flags only. The child resolves the same config,
	// environment and saved credentials as a foreground invocation.
	var args []string
	flag.Visit(func(f *flag.Flag) {
		args = append(args, "--"+f.Name, f.Value.String())
	})
	child := exec.Command(executable, args...)
	child.Stderr = log
	child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := child.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- child.Wait() }()
	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-done:
			return fmt.Errorf("daemon exited during startup (%v), see %s", err, paths.log)
		case <-deadline.C:
			_ = child.Process.Signal(syscall.SIGTERM)
			return fmt.Errorf("daemon startup timed out, see %s", paths.log)
		case <-tick.C:
			status, err := daemonRequest(paths, http.MethodGet, "/status")
			if err == nil && status.PID == child.Process.Pid {
				fmt.Printf("agentd started (pid %d)\nlog %s\n", status.PID, paths.log)
				return nil
			}
		}
	}
}

type daemonControl struct {
	server *http.Server
	lock   *os.File
}

func openDaemonControl(configPath string, shutdown context.CancelFunc) (*daemonControl, error) {
	paths, err := pathsForDaemon(configPath)
	if err != nil {
		return nil, err
	}
	if err := prepareDaemonDirectory(filepath.Dir(paths.socket)); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(paths.socket+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("daemon is already running for this configuration: %w", err)
	}
	if err := os.Remove(paths.socket); err != nil && !errors.Is(err, os.ErrNotExist) {
		lock.Close()
		return nil, err
	}
	listener, err := net.Listen("unix", paths.socket)
	if err != nil {
		lock.Close()
		return nil, err
	}
	if err := os.Chmod(paths.socket, 0600); err != nil {
		listener.Close()
		lock.Close()
		return nil, err
	}
	mux := http.NewServeMux()
	handler := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(daemonStatus{PID: os.Getpid()})
	}
	mux.HandleFunc("GET /status", handler)
	mux.HandleFunc("POST /shutdown", func(w http.ResponseWriter, r *http.Request) {
		handler(w, r)
		w.(http.Flusher).Flush()
		shutdown()
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = server.Serve(listener) }()
	return &daemonControl{server: server, lock: lock}, nil
}

func (c *daemonControl) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.server.Shutdown(ctx); err != nil {
		_ = c.server.Close()
	}
	_ = c.lock.Close()
}
