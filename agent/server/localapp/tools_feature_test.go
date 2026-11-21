package localapp

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWorkspaceToolFeatures(t *testing.T) {
	workspace := t.TempDir()
	host, _, err := newTools(workspace, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer host.root.Close()
	if _, err := host.edit("hello.txt", "", "one\ntwo\nthree\n"); err != nil {
		t.Fatal(err)
	}
	if _, err := host.edit("hello.txt", "", "overwrite"); err == nil {
		t.Fatal("creation overwrote an existing file")
	}
	if _, err := host.edit("hello.txt", "two", "second"); err != nil {
		t.Fatal(err)
	}
	page, err := host.read("hello.txt", 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	read := page.(map[string]any)
	if read["text"] != "2\tsecond\n" || read["nextOffset"] != 3 || read["hasMore"] != true {
		t.Fatalf("page: %v", page)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(workspace, "link")); err != nil {
		t.Fatal(err)
	}
	if _, err := host.read("link", 1, 1); err == nil {
		t.Fatal("read escaped the workspace")
	}
	if _, err := host.edit("link", "outside", "changed"); err == nil {
		t.Fatal("edited a symlink")
	}
	if _, err := host.read("../outside", 1, 1); err == nil {
		t.Fatal("relative path escaped workspace")
	}
	if err := os.WriteFile(filepath.Join(workspace, "long"), []byte(strings.Repeat("x", outputLimit)), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := host.read("long", 1, 1); err == nil {
		t.Fatal("overlong line cannot advance pagination")
	}
	if _, err := host.readOutput("../tool-stolen.log", 0); err == nil {
		t.Fatal("outputId accepted traversal")
	}
}

func TestCommandOutputPagingAndCancellation(t *testing.T) {
	host, _, err := newTools(t.TempDir(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer host.root.Close()
	out, err := host.command(context.Background(), "/bin/sh", []string{"-c", "yes x | head -c 9000000"})
	if err != nil {
		t.Fatal(err)
	}
	result := out.(map[string]any)
	if result["truncated"] != true || len(result["output"].(string)) != outputLimit || result["savedBytes"] != int64(8*1024*1024) || result["discardedBytes"] != int64(9000000-8*1024*1024) {
		t.Fatalf("output budgets: %v", result)
	}
	page, err := host.readOutput(result["outputId"].(string), 8*1024*1024-outputLimit)
	if err != nil {
		t.Fatal(err)
	}
	if page.(map[string]any)["hasMore"] != false || page.(map[string]any)["nextOffset"] != 8*1024*1024 {
		t.Fatalf("last output page: %v", page)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	out, err = host.command(ctx, "/bin/sh", []string{"-c", "sleep 30 & wait"})
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(started) > 2*time.Second || out.(map[string]any)["interrupted"] == nil {
		t.Fatalf("command cancellation: %v", out)
	}
}

func TestBackgroundShellSnapshotStreamsOutputAndElapsedTime(t *testing.T) {
	host, _, err := newTools(t.TempDir(), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer host.root.Close()
	defer host.stopBackground()
	started, err := host.startBackground("fixture-session", "printf 'ready\\n'; sleep 3")
	if err != nil {
		t.Fatal(err)
	}
	id := started.(map[string]any)["shellId"].(string)
	if got := host.backgroundSnapshot("another-session"); len(got) != 0 {
		t.Fatalf("background shell leaked across sessions: %v", got)
	}
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		items := host.backgroundSnapshot()
		if len(items) == 1 && strings.Contains(items[0]["output"].(string), "ready") {
			if items[0]["id"] != id || items[0]["status"] != "running" || items[0]["elapsedSeconds"].(int64) < 0 {
				t.Fatalf("background shell snapshot: %v", items[0])
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("background shell output did not reach its snapshot")
}

func TestBackgroundShellCompletionStartsNextTurn(t *testing.T) {
	app, err := OpenWithOptions(t.TempDir(), Options{
		Workspace: t.TempDir(), Model: recoveryModel{}, ModelID: "background-shell-model",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	created, err := app.CreateSession(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	sid := created["sessionId"].(string)
	app.tools.onComplete = app.completeBackgroundShell
	if _, err := app.tools.startBackground(sid, "printf 'build finished\\n'; exit 7"); err != nil {
		t.Fatal(err)
	}
	snapshot := awaitFeature(t, app, sid, func(snapshot map[string]any) bool {
		if snapshot["status"] != "idle" {
			return false
		}
		for _, raw := range snapshot["entries"].([]any) {
			entry := raw.(map[string]any)
			if entry["kind"] == "assistant" && entry["text"] == "Recovered after process termination" {
				return true
			}
		}
		return false
	})
	foundCompletion := false
	for _, raw := range snapshot["entries"].([]any) {
		entry := raw.(map[string]any)
		if entry["kind"] == "input" && strings.Contains(entry["text"].(string), "Background shell completed.") {
			foundCompletion = strings.Contains(entry["text"].(string), "Exit code: 7") && strings.Contains(entry["text"].(string), "build finished")
		}
	}
	if !foundCompletion {
		t.Fatalf("background shell result was not delivered into the new turn: %v", snapshot["entries"])
	}
}

func TestConcurrentInputsAreDurable(t *testing.T) {
	app, err := OpenWithOptions(t.TempDir(), Options{Workspace: t.TempDir(), Model: recoveryModel{}, ModelID: "concurrent-model"})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	created, _ := app.CreateSession(context.Background(), nil)
	sid := created["sessionId"].(string)
	var group sync.WaitGroup
	for i := 0; i < 20; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := app.SendMessage(context.Background(), map[string]any{"sessionId": sid, "text": "queued input"}); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	snapshot := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	inputs := 0
	for _, entry := range snapshot["entries"].([]any) {
		if entry.(map[string]any)["kind"] == "input" {
			inputs++
		}
	}
	if inputs != 20 {
		t.Fatalf("durable inputs = %d", inputs)
	}
}
