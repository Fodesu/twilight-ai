package main_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// Exercise the installed entry points and their shared on-disk contract.
// Set TWILIGHT_AGENT_TEST_CLI to a built Rust client to enable this feature test.
func TestLoginAndConfiguration(t *testing.T) {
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
	configPath := filepath.Join(dir, "settings", "config.json")
	daemon := filepath.Join(dir, "agentd")
	if out, err := exec.CommandContext(ctx, "go", "build", "-race", "-o", daemon, ".").CombinedOutput(); err != nil {
		t.Fatalf("build daemon: %s %v", out, err)
	}
	env := cleanAgentEnv()
	// Client and daemon resolve defaults identically on every supported OS.
	for _, fixture := range []struct {
		name, xdg, override, want string
	}{
		{"home", "", "", filepath.Join(dir, ".config", "twilight", "config.json")},
		{"xdg", filepath.Join(dir, "xdg"), "", filepath.Join(dir, "xdg", "twilight", "config.json")},
		{"explicit environment", filepath.Join(dir, "xdg"), filepath.Join(dir, "custom.json"), filepath.Join(dir, "custom.json")},
	} {
		t.Run("config path "+fixture.name, func(t *testing.T) {
			pathEnv := append(append([]string{}, env...), "HOME="+dir, "XDG_CONFIG_HOME="+fixture.xdg)
			if fixture.override != "" {
				pathEnv = append(pathEnv, "TWILIGHT_AGENT_CONFIG="+fixture.override)
			}
			client := exec.CommandContext(ctx, cli, "config", "path")
			client.Env = pathEnv
			out, err := client.CombinedOutput()
			if err != nil || strings.TrimSpace(string(out)) != fixture.want {
				t.Fatalf("client config path: %s %v, want %s", out, err, fixture.want)
			}
			server := exec.CommandContext(ctx, daemon, "--help")
			server.Env = pathEnv
			out, err = server.CombinedOutput()
			if err != nil || !strings.Contains(string(out), fixture.want) {
				t.Fatalf("daemon config path: %s %v, want %s", out, err, fixture.want)
			}
		})
	}
	run := func(stdin string, extraEnv []string, args ...string) (string, error) {
		t.Helper()
		cmd := exec.CommandContext(ctx, cli, append([]string{"--config", configPath}, args...)...)
		cmd.Env = append(append([]string{}, env...), extraEnv...)
		cmd.Stdin = strings.NewReader(stdin)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}
	requireRun := func(stdin string, extraEnv []string, args ...string) string {
		t.Helper()
		out, err := run(stdin, extraEnv, args...)
		if err != nil {
			t.Fatalf("CLI %v: %s %v", args, out, err)
		}
		if strings.Contains(out, "-secret") {
			t.Fatal("CLI exposed a credential")
		}
		return out
	}

	var mu sync.Mutex
	var auth []string
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		credential := r.Header.Get("Authorization")
		if r.URL.Path == "/messages" {
			credential = "x-api-key " + r.Header.Get("X-Api-Key")
		}
		auth = append(auth, credential)
		mu.Unlock()
		var req struct{ Model string }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Model != "fixture-model" {
			t.Errorf("provider request: model=%q error=%v", req.Model, err)
			http.Error(w, "invalid model", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		if r.URL.Path == "/messages" {
			for _, event := range []struct{ name, data string }{
				{"message_start", `{"type":"message_start","message":{"id":"msg_fixture","type":"message","model":"fixture-model","role":"assistant","content":[],"usage":{"input_tokens":1,"output_tokens":0}}}`},
				{"content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`},
				{"content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Authenticated fixture answer"}}`},
				{"content_block_stop", `{"type":"content_block_stop","index":0}`},
				{"message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":3}}`},
				{"message_stop", `{"type":"message_stop"}`},
			} {
				fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.name, event.data)
			}
			return
		}
		fmt.Fprint(w, "data: {\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Authenticated fixture answer\"}}]}\n\n")
		fmt.Fprint(w, "data: {\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer provider.Close()

	// Login creates both files without a running daemon and hides the key.
	requireRun("saved-secret\n", nil, "login", "--provider", "openai-completions", "--model", "fixture-model", "--base-url", provider.URL, "--api-key-stdin")
	for _, name := range []string{"config.json", "credentials.json", ".config.lock"} {
		info, err := os.Stat(filepath.Join(filepath.Dir(configPath), name))
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("private file %s: %v %v", name, info, err)
		}
	}
	requireRun("", nil, "login", "--status")
	show := requireRun("", []string{"TWILIGHT_AGENT_MODEL=override-model"}, "config", "show")
	if !strings.Contains(show, "override-model") {
		t.Fatalf("environment did not override model: %s", show)
	}
	if out, err := run("", nil, "config", "init"); err == nil {
		t.Fatalf("init overwrote existing configuration: %s", out)
	}

	// Save the client endpoint and daemon options in the shared config.
	raw, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	var settings map[string]any
	if err := json.Unmarshal(raw, &settings); err != nil {
		t.Fatal(err)
	}
	writeSettings := func() {
		t.Helper()
		raw, err := json.Marshal(settings)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(configPath, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	settings["listen"] = "127.0.0.1:0"
	settings["data_dir"] = filepath.Join(dir, "data")
	settings["workspace"] = dir
	writeSettings()

	start := func(extraEnv []string, flags ...string) func() {
		t.Helper()
		cmd := exec.CommandContext(ctx, daemon, append([]string{"--config", configPath}, flags...)...)
		cmd.Env = append(append([]string{}, env...), extraEnv...)
		var stdout bytes.Buffer
		cmd.Stdout = &stdout
		stderr, err := cmd.StderrPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		stopped := false
		stop := func() {
			if stopped {
				return
			}
			stopped = true
			_ = cmd.Process.Signal(syscall.SIGTERM)
			if err := cmd.Wait(); err != nil {
				t.Errorf("daemon exit: %v", err)
			}
			if stdout.Len() != 0 {
				t.Errorf("daemon wrote to stdout: %s", stdout.String())
			}
		}
		t.Cleanup(stop)
		scanner := bufio.NewScanner(stderr)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.Contains(line, "-secret") {
				t.Fatal("daemon exposed a credential")
			}
			if !strings.Contains(line, "agent server listening") {
				t.Log(line)
				continue
			}
			for _, field := range strings.Fields(line) {
				if strings.HasPrefix(field, "address=") {
					address := strings.TrimPrefix(field, "address=")
					if _, _, err := net.SplitHostPort(address); err != nil {
						t.Fatal(err)
					}
					settings["rpc"] = "http://" + address
					writeSettings()
					go func() {
						for scanner.Scan() {
						}
					}()
					return stop
				}
			}
		}
		t.Fatal("daemon did not start")
		return stop
	}

	// Both programs accept the same TUI options and preserve them on login.
	for _, position := range []string{"top", "bottom"} {
		settings["tui"] = map[string]any{"status_position": position}
		writeSettings()
		requireRun("saved-secret\n", nil, "login", "--model", "fixture-model", "--api-key-stdin")
		var shown struct {
			TUI struct {
				StatusPosition string `json:"status_position"`
			} `json:"tui"`
		}
		if err := json.Unmarshal([]byte(requireRun("", nil, "config", "show")), &shown); err != nil || shown.TUI.StatusPosition != position {
			t.Fatalf("TUI configuration after login: %+v %v", shown.TUI, err)
		}
		stop := start(nil)
		requireRun("", nil, "status")
		stop()
	}
	delete(settings, "tui")
	writeSettings()

	// Normal client RPC routing and authenticated model calls use only the file.
	for _, credentialEnv := range [][]string{nil, {"OPENAI_API_KEY=override-secret"}} {
		stop := start(credentialEnv)
		requireRun("", nil, "status")
		rpcURL := settings["rpc"].(string)
		settings["rpc"] = "invalid-file-endpoint"
		writeSettings()
		requireRun("", nil, "--rpc", rpcURL, "status")
		settings["rpc"] = rpcURL
		writeSettings()
		answer := requireRun("", nil, "run", "greet")
		if !strings.Contains(answer, "Authenticated fixture answer") {
			t.Fatalf("missing provider answer: %s", answer)
		}
		stop()
	}
	mu.Lock()
	if len(auth) != 2 || auth[0] != "Bearer saved-secret" || auth[1] != "Bearer override-secret" {
		t.Errorf("authentication source mismatch, received %d requests", len(auth))
	}
	mu.Unlock()

	// Configured keys and provider-specific overrides work through real model calls.
	for _, fixture := range []struct {
		name, provider, key, wantKey, source string
		env                                  []string
	}{
		{"literal key", "openai-completions", "config-secret", "config-secret", "(key)", nil},
		{"key reference", "openai-completions", "${TWILIGHT_AGENT_TEST_KEY}", "reference-secret", "(key)", []string{"TWILIGHT_AGENT_TEST_KEY=reference-secret"}},
		{"generic key override", "openai-completions", "${TWILIGHT_AGENT_TEST_UNSET}", "generic-secret", "TWILIGHT_AGENT_KEY", []string{"TWILIGHT_AGENT_KEY=generic-secret"}},
		{"provider key override", "openai-completions", "${TWILIGHT_AGENT_TEST_UNSET}", "override-secret", "OPENAI_API_KEY", []string{"TWILIGHT_AGENT_KEY=generic-secret", "OPENAI_API_KEY=override-secret"}},
		{"literal environment key", "openai-completions", "${TWILIGHT_AGENT_TEST_UNSET}", "literal-${UNSET}-secret", "TWILIGHT_AGENT_KEY", []string{"TWILIGHT_AGENT_KEY=literal-${UNSET}-secret"}},
		{"empty key fallback", "openai-completions", "", "saved-secret", "credentials.json", nil},
		{"anthropic configured key", "anthropic", "config-secret", "config-secret", "(key)", []string{"OPENAI_API_KEY=unrelated-secret"}},
		{"anthropic key override", "anthropic", "${TWILIGHT_AGENT_TEST_UNSET}", "anthropic-secret", "ANTHROPIC_API_KEY", []string{"TWILIGHT_AGENT_KEY=generic-secret", "ANTHROPIC_API_KEY=anthropic-secret"}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			settings["provider"] = fixture.provider
			settings["key"] = fixture.key
			settings["data_dir"] = filepath.Join(dir, strings.ReplaceAll(fixture.name, " ", "-"))
			writeSettings()
			show := requireRun("", fixture.env, "config", "show")
			var shown struct{ Key string }
			if err := json.Unmarshal([]byte(show), &shown); err != nil {
				t.Fatal(err)
			}
			wantRedaction := "[redacted]"
			if fixture.key == "" {
				wantRedaction = ""
			}
			if shown.Key != wantRedaction {
				t.Fatal("config show did not redact key")
			}
			status := requireRun("", fixture.env, "login", "--status")
			if !strings.Contains(status, fixture.source) {
				t.Fatalf("credential source mismatch: %s", status)
			}
			if fixture.name == "key reference" {
				requireRun("", fixture.env, "logout")
				requireRun("", fixture.env, "login", "--status")
				requireRun("saved-secret\n", fixture.env, "login", "--api-key-stdin")
				raw, err := os.ReadFile(configPath)
				if err != nil {
					t.Fatal(err)
				}
				var persisted struct{ Key string }
				if err := json.Unmarshal(raw, &persisted); err != nil || persisted.Key != fixture.key {
					t.Fatal("login rewrote the configured key reference")
				}
			}
			stop := start(fixture.env)
			// RPC clients use the daemon's credentials, even when their own
			// environment cannot resolve the configured secret reference.
			requireRun("", nil, "status")
			requireRun("", nil, "sessions")
			answer := requireRun("", nil, "run", "greet")
			if !strings.Contains(answer, "Authenticated fixture answer") {
				t.Fatalf("missing configured-key answer: %s", answer)
			}
			stop()
			prefix := "Bearer "
			if fixture.provider == "anthropic" {
				prefix = "x-api-key "
			}
			mu.Lock()
			matched := auth[len(auth)-1] == prefix+fixture.wantKey
			mu.Unlock()
			if !matched {
				t.Fatal("provider received the wrong credential")
			}
		})
	}
	delete(settings, "key")
	settings["provider"] = "openai-completions"
	settings["data_dir"] = filepath.Join(dir, "data")
	writeSettings()

	// Every shared field supports environment overrides and string references.
	savedSettings := make(map[string]any, len(settings))
	for key, value := range settings {
		savedSettings[key] = value
	}
	for _, fixture := range []struct {
		name string
		env  []string
	}{
		{"field overrides", []string{
			"TWILIGHT_AGENT_PROVIDER=openai-completions",
			"TWILIGHT_AGENT_MODEL=fixture-model",
			"TWILIGHT_AGENT_BASE_URL=" + provider.URL,
			"TWILIGHT_AGENT_RPC=http://127.0.0.1:7337",
			"TWILIGHT_AGENT_LISTEN=127.0.0.1:0",
			"TWILIGHT_AGENT_HOME=" + filepath.Join(dir, "legacy-unused"),
			"TWILIGHT_AGENT_DATA_DIR=" + filepath.Join(dir, "env-data"),
			"TWILIGHT_AGENT_WORKSPACE=" + dir,
			"TWILIGHT_AGENT_CONTEXT_WINDOW=32768",
		}},
		{"string references", []string{
			"TWILIGHT_AGENT_TEST_ROOT=" + dir,
			"TWILIGHT_AGENT_TEST_ENDPOINT=" + provider.URL,
			"TWILIGHT_AGENT_TEST_MODEL=fixture-model",
			"TWILIGHT_AGENT_TEST_PROVIDER=openai-completions",
			"TWILIGHT_AGENT_TEST_RPC=http://127.0.0.1:7337",
			"TWILIGHT_AGENT_TEST_LISTEN=127.0.0.1:0",
		}},
		{"legacy data directory", []string{
			"TWILIGHT_AGENT_HOME=" + filepath.Join(dir, "env-data"),
		}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			settings["provider"] = "${TWILIGHT_AGENT_TEST_PROVIDER}"
			settings["model"] = "${TWILIGHT_AGENT_TEST_MODEL}"
			settings["base_url"] = "${TWILIGHT_AGENT_TEST_ENDPOINT}"
			settings["rpc"] = "${TWILIGHT_AGENT_TEST_RPC}"
			settings["listen"] = "${TWILIGHT_AGENT_TEST_LISTEN}"
			settings["data_dir"] = "${TWILIGHT_AGENT_TEST_ROOT}/env-data"
			settings["workspace"] = "${TWILIGHT_AGENT_TEST_ROOT}"
			settings["context_window"] = 32768
			if fixture.name == "field overrides" {
				settings["context_window"] = 1
			}
			if fixture.name == "legacy data directory" {
				for key, value := range savedSettings {
					settings[key] = value
				}
				settings["context_window"] = 32768
			}
			writeSettings()
			out := requireRun("", fixture.env, "config", "show")
			var effective map[string]any
			if err := json.Unmarshal([]byte(out), &effective); err != nil {
				t.Fatal(err)
			}
			for key, want := range map[string]any{
				"provider": "openai-completions", "model": "fixture-model",
				"base_url": provider.URL, "data_dir": filepath.Join(dir, "env-data"),
				"workspace": dir, "listen": "127.0.0.1:0", "context_window": float64(32768),
			} {
				if effective[key] != want {
					t.Errorf("effective %s = %v, want %v", key, effective[key], want)
				}
			}
			requireRun("", fixture.env, "login", "--status")
			stop := start(fixture.env)
			requireRun("", fixture.env, "--rpc", settings["rpc"].(string), "status")
			stop()
			if _, err := os.Stat(filepath.Join(dir, "env-data")); err != nil {
				t.Fatalf("daemon ignored data directory: %v", err)
			}
		})
	}
	for key, value := range savedSettings {
		settings[key] = value
	}
	writeSettings()
	// Explicit flags replace even unresolved file values and malformed env values.
	settings["listen"] = "${TWILIGHT_AGENT_TEST_UNSET}"
	settings["workspace"] = "${TWILIGHT_AGENT_TEST_UNSET}"
	settings["data_dir"] = "${TWILIGHT_AGENT_TEST_UNSET}"
	writeSettings()
	stop := start([]string{"TWILIGHT_AGENT_CONTEXT_WINDOW=invalid"},
		"--listen", "127.0.0.1:0", "--workspace", dir,
		"--data-dir", filepath.Join(dir, "flag-data"), "--context-window", "32768")
	stop()
	for key, value := range savedSettings {
		settings[key] = value
	}
	settings["rpc"] = "${TWILIGHT_AGENT_TEST_UNSET}"
	writeSettings()
	// The connection can fail after resolution, but the unused reference must pass.
	if out, err := run("", nil, "--rpc", "http://127.0.0.1:1", "status"); err == nil || strings.Contains(out, "TWILIGHT_AGENT_TEST_UNSET") {
		t.Fatalf("RPC flag did not replace unresolved file setting: %s %v", out, err)
	}
	for key, value := range savedSettings {
		settings[key] = value
	}
	writeSettings()
	for _, fixture := range []struct {
		name, value string
	}{
		{"unset reference", "${TWILIGHT_AGENT_TEST_UNSET}"},
		{"empty reference", "${}"},
		{"unclosed reference", "${TWILIGHT_AGENT_TEST_UNSET"},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			settings["workspace"] = fixture.value
			writeSettings()
			if out, err := run("", nil, "config", "show"); err == nil || !strings.Contains(out, "workspace") {
				t.Fatalf("client reference diagnostic: %s %v", out, err)
			}
			cmd := exec.CommandContext(ctx, daemon, "--config", configPath)
			cmd.Env = env
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Run(); err == nil || stdout.Len() != 0 || !strings.Contains(stderr.String(), "workspace") {
				t.Fatalf("daemon reference diagnostic: stdout=%q stderr=%q error=%v", stdout.String(), stderr.String(), err)
			}
		})
	}
	settings["workspace"] = dir
	writeSettings()
	for _, value := range []string{"invalid", "0", "-1", "18446744073709551616"} {
		t.Run("invalid environment context "+value, func(t *testing.T) {
			extraEnv := []string{"TWILIGHT_AGENT_CONTEXT_WINDOW=" + value}
			if out, err := run("", extraEnv, "config", "show"); err == nil || !strings.Contains(out, "TWILIGHT_AGENT_CONTEXT_WINDOW") {
				t.Fatalf("client context diagnostic: %s %v", out, err)
			}
			cmd := exec.CommandContext(ctx, daemon, "--config", configPath)
			cmd.Env = append(append([]string{}, env...), extraEnv...)
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Run(); err == nil || stdout.Len() != 0 || !strings.Contains(stderr.String(), "TWILIGHT_AGENT_CONTEXT_WINDOW") {
				t.Fatalf("daemon context diagnostic: stdout=%q stderr=%q error=%v", stdout.String(), stderr.String(), err)
			}
		})
	}

	// A different connection cannot use the key for the original endpoint.
	settings["base_url"] = "http://127.0.0.1:1"
	writeSettings()
	if out, err := run("", nil, "login", "--status"); err == nil {
		t.Fatalf("credential leaked across endpoints: %s", out)
	}
	settings["base_url"] = provider.URL + "/"
	writeSettings()
	requireRun("", nil, "login", "--status")
	requireRun("", nil, "logout")
	if out, err := run("", nil, "login", "--status"); err == nil {
		t.Fatalf("logout left active credential: %s", out)
	}
	requireRun("", []string{"OPENAI_API_KEY=override-secret"}, "login", "--status")

	// Independent terminals update the shared store without losing other keys.
	type loginResult struct {
		out string
		err error
	}
	results := make(chan loginResult, 3)
	for _, name := range []string{"openai", "openai-completions", "anthropic"} {
		go func() {
			out, err := run("concurrent-secret\n", nil, "login", "--provider", name, "--model", "fixture-model", "--base-url", "", "--api-key-stdin")
			results <- loginResult{out, err}
		}()
	}
	for range 3 {
		result := <-results
		if result.err != nil || strings.Contains(result.out, "concurrent-secret") {
			t.Fatalf("concurrent login: %s %v", result.out, result.err)
		}
	}
	var credentials struct{ Credentials map[string]string }
	raw, err = os.ReadFile(filepath.Join(filepath.Dir(configPath), "credentials.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &credentials); err != nil || len(credentials.Credentials) != 3 {
		t.Fatalf("concurrent login lost keys: count=%d error=%v", len(credentials.Credentials), err)
	}

	// Both entry points reject invalid settings before opening a connection.
	for _, fixture := range []struct{ name, data string }{
		{"unknown setting", `{"modle":"fixture-model"}`},
		{"invalid context budget", `{"context_window":0}`},
		{"wrong type", `{"model":123}`},
		{"invalid URL", `{"base_url":"ftp://example.com"}`},
		{"multiple documents", `{} {}`},
		{"null document", `null`},
		{"null setting", `{"model":null}`},
		{"invalid TUI position", `{"tui":{"status_position":"sideways"}}`},
		{"null TUI position", `{"tui":{"status_position":null}}`},
		{"unknown TUI field", `{"tui":{"status_placement":"top"}}`},
		{"wrong key type", `{"key":["diagnostic-secret"]}`},
		{"invalid key value", `{"key":"diagnostic-secret\ninvalid"}`},
		{"secret in wrong field", `{"key":"config-secret","context_window":"diagnostic-secret"}`},
		{"missing key reference", `{"key":"${TWILIGHT_AGENT_TEST_UNSET}"}`},
		{"malformed JSON with key", `{"key":"diagnostic-secret","context_window": bad}`},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			if err := os.WriteFile(configPath, []byte(fixture.data), 0o600); err != nil {
				t.Fatal(err)
			}
			if out, err := run("", nil, "config", "show"); err == nil || strings.Contains(out, "-secret") {
				t.Fatalf("client invalid config diagnostic failed, error=%v", err)
			}
			cmd := exec.CommandContext(ctx, daemon, "--config", configPath)
			cmd.Env = env
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Run(); err == nil || stdout.Len() != 0 || stderr.Len() == 0 || strings.Contains(stderr.String(), "-secret") {
				t.Fatalf("daemon invalid config diagnostic failed, error=%v", err)
			}
		})
	}
}

func cleanAgentEnv() []string {
	var env []string
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "TWILIGHT_AGENT_") || strings.HasPrefix(entry, "OPENAI_API_KEY=") || strings.HasPrefix(entry, "ANTHROPIC_API_KEY=") {
			continue
		}
		env = append(env, entry)
	}
	return env
}
