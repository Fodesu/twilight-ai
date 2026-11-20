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
		return sdk.ModelResult{}, errors.New("activity fixture failure")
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
			final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == status })["activity"].(map[string]any)
			if final["outcome"] != outcome || final["turnId"] != running["turnId"] || final["startedAtUnixMilli"] != running["startedAtUnixMilli"] || final["completedAtUnixMilli"].(float64) < running["startedAtUnixMilli"].(float64) {
				t.Fatalf("final activity: %v, started: %v", final, running)
			}
			for offset := 0; offset < 2; offset++ {
				page, err := app.GetTranscript(ctx, map[string]any{"sessionId": sid, "limit": float64(1), "offset": float64(offset)})
				if err != nil || !reflect.DeepEqual(page["activity"], final) {
					t.Fatalf("paginated activity: %v, %v", page, err)
				}
			}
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
			if outcome == "completed" {
				if _, err := app.SendMessage(ctx, map[string]any{"sessionId": sid, "text": "next turn"}); err != nil {
					t.Fatal(err)
				}
				next := awaitFeature(t, app, sid, func(s map[string]any) bool {
					return s["status"] == "idle" && s["activity"].(map[string]any)["turnId"] != final["turnId"]
				})["activity"].(map[string]any)
				if next["startedAtUnixMilli"].(float64) < final["completedAtUnixMilli"].(float64) {
					t.Fatalf("next turn reused previous timing: %v", next)
				}
			}
		})
	}
}
