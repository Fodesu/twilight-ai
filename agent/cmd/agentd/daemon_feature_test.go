package main_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestDaemonLifecycleThroughCLI(t *testing.T) {
	cli := os.Getenv("TWILIGHT_AGENT_TEST_CLI")
	if cli == "" {
		t.Skip("set TWILIGHT_AGENT_TEST_CLI to the Rust client binary")
	}
	cli, err := filepath.Abs(cli)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	dir := t.TempDir()
	daemon := filepath.Join(dir, "agentd")
	if out, err := exec.CommandContext(ctx, "go", "build", "-race", "-o", daemon, ".").CombinedOutput(); err != nil {
		t.Fatalf("build daemon: %s %v", out, err)
	}
	for _, source := range []string{"environment", "saved credentials"} {
		t.Run(source, func(t *testing.T) {
			root := filepath.Join(dir, strings.ReplaceAll(source, " ", "-"))
			if err := os.MkdirAll(root, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(root, "config.json")
			settings := map[string]any{
				"listen": "127.0.0.1:0", "workspace": root,
				"data_dir": filepath.Join(root, "sessions"),
				"provider": "openai-completions", "model": "fixture-model",
				"tui": map[string]any{"startup_session": "resume_latest"},
			}
			if source == "environment" {
				settings["key"] = "${OPENAI_API_KEY}"
			}
			raw, _ := json.Marshal(settings)
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			env := append(cleanAgentEnv(), "XDG_CONFIG_HOME="+root)
			if source == "environment" {
				env = append(env, "OPENAI_API_KEY=environment-secret")
			}
			run := func(input string, args ...string) (string, error) {
				command := exec.CommandContext(ctx, cli, append([]string{"--config", path}, args...)...)
				command.Env = env
				command.Stdin = strings.NewReader(input)
				output, err := command.CombinedOutput()
				if strings.Contains(string(output), "-secret") {
					t.Fatalf("CLI exposed a credential: %s", output)
				}
				return string(output), err
			}
			manage := func(action string) string {
				t.Helper()
				out, err := run("", "daemon", "--binary", daemon, action)
				if err != nil {
					t.Fatalf("daemon %s: %s %v", action, out, err)
				}
				return out
			}
			t.Cleanup(func() {
				out, err := run("", "daemon", "--binary", daemon, "stop")
				if err != nil {
					t.Errorf("cleanup daemon: %s %v", out, err)
				}
			})
			if source == "saved credentials" {
				if out, err := run("saved-secret\n", "login", "--api-key-stdin"); err != nil {
					t.Fatalf("login: %s %v", out, err)
				}
			}
			if out := manage("status"); !strings.Contains(out, "agentd stopped") {
				t.Fatal(out)
			}
			pidPattern := regexp.MustCompile(`pid (\d+)`)
			initial := pidPattern.FindString(manage("start"))
			if initial == "" {
				t.Fatal("start did not report its PID")
			}
			if out := manage("start"); !strings.Contains(out, "already running") || !strings.Contains(out, initial) {
				t.Fatalf("start was not idempotent: %s", out)
			}
			if out := manage("restart"); !strings.Contains(out, "started") || pidPattern.FindString(out) == initial {
				t.Fatalf("restart did not replace process: %s", out)
			}
			// Removing the socket models a pre-control foreground daemon. Its
			// exact config-only invocation can still be gracefully restarted.
			manage("stop")
			foreground := exec.CommandContext(ctx, daemon, "--config", path)
			foreground.Env = env
			if err := foreground.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = foreground.Process.Kill(); _ = foreground.Wait() })
			id := fmt.Sprintf("%x", sha256.Sum256([]byte(path)))[:16]
			socket := filepath.Join("/tmp", fmt.Sprintf("twilight-%d", os.Getuid()), "agentd-"+id+".sock")
			deadline := time.Now().Add(10 * time.Second)
			for {
				if _, err := os.Stat(socket); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("foreground daemon failed to start")
				}
				time.Sleep(20 * time.Millisecond)
			}
			if err := os.Remove(socket); err != nil {
				t.Fatal(err)
			}
			if out := manage("status"); !strings.Contains(out, fmt.Sprintf("pid %d", foreground.Process.Pid)) {
				t.Fatalf("legacy daemon not detected: %s", out)
			}
			manage("restart")
			// Stop and status remain usable when configuration or credentials
			// are broken, so users can always shut down their existing server.
			if err := os.WriteFile(path, []byte(`invalid-json`), 0600); err != nil {
				t.Fatal(err)
			}
			manage("stop")
			manage("stop")
			if out := manage("status"); !strings.Contains(out, "agentd stopped") {
				t.Fatal(out)
			}
			if out, err := run("", "daemon", "--binary", daemon, "start"); err == nil || !strings.Contains(out, "see ") {
				t.Fatalf("startup failure lost log location: %s %v", out, err)
			}
			logs, err := filepath.Glob(filepath.Join(root, "twilight", "log", "*.log"))
			if err != nil || len(logs) != 1 {
				t.Fatalf("daemon log files: %v %v", logs, err)
			}
			info, err := os.Stat(logs[0])
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatalf("log permissions: %v %v", info, err)
			}
			log, err := os.ReadFile(logs[0])
			if err != nil || !strings.Contains(string(log), "agent server listening") || strings.Contains(string(log), "-secret") {
				t.Fatalf("unexpected daemon log: %s %v", log, err)
			}
		})
	}
}
