package localapp

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/felinics/twilight/sdk"
)

type activityModel struct {
	entered chan struct{}
	release chan struct{}
	fail    bool
}

func (m activityModel) Generate(ctx context.Context, _ sdk.Request) (sdk.ModelResult, error) {
	select {
	case m.entered <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return sdk.ModelResult{}, ctx.Err()
	case <-m.release:
	}
	if m.fail {
		return sdk.ModelResult{}, errors.New("provider request failed: 401 Unauthorized")
	}
	return sdk.ModelResult{Text: "Activity complete", FinishReason: sdk.FinishReasonStop}, nil
}

func TestTurnActivitySurvivesPaginationRestartAndNextTurn(t *testing.T) {
	for _, outcome := range []string{"completed", "stopped", "failed"} {
		t.Run(outcome, func(t *testing.T) {
			ctx := context.Background()
			data := t.TempDir()
			model := activityModel{entered: make(chan struct{}, 1), release: make(chan struct{}), fail: outcome == "failed"}
			options := Options{Workspace: t.TempDir(), Model: model, ModelID: "activity-model"}
			app, err := OpenWithOptions(data, options)
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			created, err := app.CreateSession(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			sid := created["sessionId"].(string)
			if _, err := app.SendMessage(ctx, map[string]any{"sessionId": sid, "text": "track this work"}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-model.entered:
			case <-time.After(8 * time.Second):
				t.Fatal("provider did not start")
			}
			running := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "running" })["activity"].(map[string]any)
			if running["turnId"] == "" || running["startedAtUnixMilli"].(float64) <= 0 || running["completedAtUnixMilli"] != nil || running["phase"] != "thinking" {
				t.Fatalf("running activity: %v", running)
			}
			if outcome == "stopped" {
				if _, err := app.CancelTurn(ctx, map[string]any{"sessionId": sid}); err != nil {
					t.Fatal(err)
				}
			} else {
				close(model.release)
			}
			status := "idle"
			if outcome == "failed" {
				status = "error"
			}
			finalSnapshot := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == status })
			final := finalSnapshot["activity"].(map[string]any)
			if final["outcome"] != outcome || final["turnId"] != running["turnId"] || final["startedAtUnixMilli"] != running["startedAtUnixMilli"] || final["completedAtUnixMilli"].(float64) < running["startedAtUnixMilli"].(float64) {
				t.Fatalf("final activity: %v, started: %v", final, running)
			}
			if outcome == "failed" && finalSnapshot["errorInHistory"] != true {
				t.Fatalf("provider error was not marked as historical: %v", finalSnapshot)
			}
			for offset := 0; offset < 2; offset++ {
				page, err := app.GetTranscript(ctx, map[string]any{"sessionId": sid, "limit": float64(1), "offset": float64(offset)})
				if err != nil || !reflect.DeepEqual(page["activity"], final) {
					t.Fatalf("paginated activity: %v, %v", page, err)
				}
			}
			assertHistory := func(want []map[string]any) {
				t.Helper()
				var completions []any
				var kinds []string
				var failures []map[string]any
				for offset := 0; ; {
					page, err := app.GetTranscript(ctx, map[string]any{
						"sessionId": sid, "limit": float64(1), "offset": float64(offset),
						"includeTurnCompletions": true, "includePending": false,
					})
					if err != nil {
						t.Fatal(err)
					}
					for _, raw := range page["entries"].([]any) {
						entry := raw.(map[string]any)
						kinds = append(kinds, entry["kind"].(string))
						if entry["kind"] == string(entryTurnCompleted) {
							activity := entry["activity"].(map[string]any)
							if entry["id"] != activity["turnId"] {
								t.Fatalf("completion identity: %v", entry)
							}
							completions = append(completions, activity)
						}
						if entry["kind"] == string(entryTurnFailed) {
							failures = append(failures, entry)
						}
					}
					if page["hasMore"] != true {
						break
					}
					next := int(page["nextOffset"].(float64))
					if next <= offset {
						t.Fatalf("pagination did not advance: %v", page)
					}
					offset = next
				}
				if len(completions) != len(want) {
					t.Fatalf("completion history: %v, want %v", completions, want)
				}
				if (outcome == "failed") != (len(failures) == 1) {
					t.Fatalf("failure history: %v", failures)
				}
				if len(failures) == 1 && failures[0]["text"] != "provider request failed: 401 Unauthorized" {
					t.Fatalf("failure entry: %v", failures[0])
				}
				for i := range want {
					if !reflect.DeepEqual(completions[i], want[i]) {
						t.Fatalf("completion timing: %v, want %v", completions[i], want[i])
					}
				}
				if kinds[len(kinds)-1] != string(entryTurnCompleted) {
					t.Fatalf("completion must follow turn outputs: %v", kinds)
				}
				// Existing callers retain their transcript offsets.
				plain, err := app.GetTranscript(ctx, map[string]any{"sessionId": sid})
				if err != nil || int(plain["nextOffset"].(float64))+len(want) != len(kinds) {
					t.Fatalf("plain transcript: %v, %v", plain, err)
				}
			}
			assertHistory([]map[string]any{final})
			if err := app.Close(); err != nil {
				t.Fatal(err)
			}
			app, err = OpenWithOptions(data, options)
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			restored, err := app.GetTranscript(ctx, map[string]any{"sessionId": sid})
			if err != nil || !reflect.DeepEqual(restored["activity"], final) {
				t.Fatalf("restored activity: %v, %v", restored, err)
			}
			assertHistory([]map[string]any{final})
			stopped := errors.New("watch verified")
			if err := app.WatchSession(ctx, map[string]any{
				"sessionId": sid, "includeTurnCompletions": true, "includePending": false,
			}, func(snapshot map[string]any) error {
				entries := snapshot["entries"].([]any)
				last := entries[len(entries)-1].(map[string]any)
				if last["kind"] != string(entryTurnCompleted) || !reflect.DeepEqual(last["activity"], final) {
					t.Fatalf("watch completion: %v", snapshot)
				}
				return stopped
			}); !errors.Is(err, stopped) {
				t.Fatalf("watch: %v", err)
			}
			if outcome == "completed" {
				if _, err := app.SendMessage(ctx, map[string]any{"sessionId": sid, "text": "next turn"}); err != nil {
					t.Fatal(err)
				}
				next := awaitFeature(t, app, sid, func(s map[string]any) bool {
					return s["status"] == "idle" && s["activity"].(map[string]any)["turnId"] != final["turnId"]
				})["activity"].(map[string]any)
				assertHistory([]map[string]any{final, next})
				if next["startedAtUnixMilli"].(float64) < final["completedAtUnixMilli"].(float64) {
					t.Fatalf("next turn reused previous timing: %v", next)
				}
			}
		})
	}
}
