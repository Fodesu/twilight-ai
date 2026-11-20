package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/felinics/twilight/agent/server/localapp"
)

func TestDefaultSessionDirectoryPreservesSavedConversations(t *testing.T) {
	for _, scenario := range []struct {
		name   string
		xdg    bool
		legacy bool
	}{
		{name: "home"},
		{name: "xdg", xdg: true},
		{name: "existing home store", legacy: true},
		{name: "existing xdg store", xdg: true, legacy: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Setenv("HOME", dir)
			t.Setenv("XDG_CONFIG_HOME", "")
			configRoot := filepath.Join(dir, ".config")
			if scenario.xdg {
				configRoot = filepath.Join(dir, "xdg")
				t.Setenv("XDG_CONFIG_HOME", configRoot)
			}
			path := defaultDataDir()
			if want := filepath.Join(configRoot, "twilight", "session"); path != want {
				t.Fatalf("session directory = %q, want %q", path, want)
			}
			initial := path
			if scenario.legacy {
				root, err := os.UserConfigDir()
				if err != nil {
					t.Fatal(err)
				}
				initial = filepath.Join(root, "twilight", "agent")
			}
			app, err := localapp.Open(initial)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			created, err := app.CreateSession(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			id := created["sessionId"].(string)
			request := map[string]any{"sessionId": id, "text": "恢复自动保存的会话", "title": "Session persistence"}
			if _, err := app.SendMessage(ctx, request); err != nil {
				t.Fatal(err)
			}
			if _, err := app.SetSessionTitle(ctx, request); err != nil {
				t.Fatal(err)
			}
			if err := app.Close(); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := preserveDefaultSessions(path); err != nil {
					t.Fatal(err)
				}
			}
			reopened, err := localapp.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			page, err := reopened.ListSessions(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			items := page["sessions"].([]any)
			if len(items) != 1 || items[0].(map[string]any)["sessionId"] != id || items[0].(map[string]any)["title"] != request["title"] {
				t.Fatalf("saved session list = %#v", items)
			}
			transcript, err := reopened.GetTranscript(ctx, request)
			if err != nil {
				t.Fatal(err)
			}
			entries := transcript["entries"].([]any)
			if len(entries) != 1 || entries[0].(map[string]any)["text"] != request["text"] {
				t.Fatalf("saved transcript = %#v", entries)
			}
			if scenario.legacy {
				if target, err := os.Readlink(path); err != nil || target != initial {
					t.Fatalf("existing store link = %q, %v", target, err)
				}
			}
		})
	}
}
