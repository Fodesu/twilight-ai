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
