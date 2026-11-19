package localapp

import (
	"context"
	"testing"
)

func TestSessionInputSurvivesApplicationRestart(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	app, err := Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	created, err := app.CreateSession(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	sessionID := created["sessionId"].(string)
	if _, err := app.SendMessage(ctx, map[string]any{"sessionId": sessionID, "text": "inspect the parser"}); err != nil {
		t.Fatal(err)
	}
	immediate, err := app.GetTranscript(ctx, map[string]any{"sessionId": sessionID})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(immediate["entries"].([]any)); got != 1 {
		t.Fatalf("immediate transcript entries = %d, want 1", got)
	}
	page, err := app.ListSessions(ctx, map[string]any{"limit": float64(10)})
	if err != nil {
		t.Fatal(err)
	}
	if got := len(page["sessions"].([]any)); got != 1 {
		t.Fatalf("session count = %d, want 1", got)
	}

	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	restarted, err := Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Close()
	transcript, err := restarted.GetTranscript(ctx, map[string]any{"sessionId": sessionID})
	if err != nil {
		t.Fatal(err)
	}
	entries := transcript["entries"].([]any)
	if len(entries) != 1 {
		t.Fatalf("transcript entries = %d, want 1", len(entries))
	}
	entry := entries[0].(map[string]any)
	if entry["kind"] != "input" || entry["text"] != "inspect the parser" || entry["status"] != "submitted" {
		t.Fatalf("transcript entry = %#v", entry)
	}
}
