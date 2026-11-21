package localapp

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/agentcore/chatlog"
	"github.com/felinics/twilight/agentcore/session"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestManualCompactionOverConnectSurvivesRetryAndRestart(t *testing.T) {
	ctx := context.Background()
	model := &contextModel{summaryRelease: make(chan struct{})}
	data := t.TempDir()
	options := Options{Workspace: t.TempDir(), Model: model, ModelID: "manual-compact"}
	app, err := OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	defer func() {
		select {
		case <-model.summaryRelease:
		default:
			close(model.summaryRelease)
		}
	}()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	client := connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient,
		server.URL+"/twilight.agent.v1.AgentService/CompactSession", connect.WithProtoJSON())
	for _, scenario := range []struct {
		name string
		req  map[string]any
		code connect.Code
	}{
		{"missing session", map[string]any{}, connect.CodeInvalidArgument},
		{"empty context", map[string]any{"sessionId": sid}, connect.CodeFailedPrecondition},
		{"empty identity", map[string]any{"sessionId": sid, "compactId": ""}, connect.CodeInvalidArgument},
		{"invalid identity", map[string]any{"sessionId": sid, "compactId": 1}, connect.CodeInvalidArgument},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			msg, _ := structpb.NewStruct(scenario.req)
			_, err := client.CallUnary(ctx, connect.NewRequest(msg))
			if connect.CodeOf(err) != scenario.code {
				t.Fatalf("expected %s, got %v", scenario.code, err)
			}
		})
	}
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "Keep the implementation decisions"})
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	req := map[string]any{"sessionId": sid, "compactId": "manual-1"}
	started := rpcFeature(t, server.URL, "CompactSession", req)
	if started["compactId"] != "manual-1" || started["compactStatus"] != "pending" {
		t.Fatalf("manual compaction was not accepted: %v", started)
	}
	pending := awaitFeature(t, app, sid, func(s map[string]any) bool {
		return len(s["compactions"].([]any)) == 1 && model.summaries.Load() == 1
	})
	activity := pending["activity"].(map[string]any)
	if activity["compactId"] != "manual-1" || activity["phase"] != "compacting" || activity["completedAtUnixMilli"] != nil {
		t.Fatalf("manual compaction did not start its own activity: %v", activity)
	}
	for _, id := range []string{"manual-1", "duplicate-click"} {
		retry := rpcFeature(t, server.URL, "CompactSession", map[string]any{"sessionId": sid, "compactId": id})
		if retry["compactId"] != "manual-1" || retry["compactStatus"] != "pending" {
			t.Fatalf("duplicate compaction started new work: %v", retry)
		}
	}
	close(model.summaryRelease)
	final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	completed := final["activity"].(map[string]any)
	if completed["compactId"] != "manual-1" || completed["outcome"] != "completed" || completed["startedAtUnixMilli"] != activity["startedAtUnixMilli"] || completed["completedAtUnixMilli"].(float64) < activity["startedAtUnixMilli"].(float64) {
		t.Fatalf("manual compaction timing was not completed: %v", completed)
	}
	if len(final["entries"].([]any)) != 3 || len(final["compactions"].([]any)) != 0 {
		t.Fatalf("manual compaction changed the visible conversation: %v", final)
	}
	current, err := chatlog.ReadContext(ctx, app.kernel.Projections, session.SessionID(sid))
	if err != nil || len(current.Entries) != 1 || current.Entries[0].Kind != chatlog.EntrySummary {
		t.Fatalf("short session context was not replaced by its summary: %+v, %v", current, err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	restored := httptest.NewServer(connectrpc.NewHandler(reopened.Methods()))
	defer restored.Close()
	snapshot := rpcFeature(t, restored.URL, "GetTranscript", map[string]any{"sessionId": sid})
	restoredActivity := snapshot["activity"].(map[string]any)
	finalActivity := final["activity"].(map[string]any)
	for _, field := range []string{"compactId", "startedAtUnixMilli", "completedAtUnixMilli", "outcome"} {
		if restoredActivity[field] != finalActivity[field] {
			t.Fatalf("manual compaction activity field %q changed after restart: got %v, want %v", field, restoredActivity[field], finalActivity[field])
		}
	}
	retry := rpcFeature(t, restored.URL, "CompactSession", req)
	if retry["compactStatus"] != "applied" || model.summaries.Load() != 1 {
		t.Fatalf("completed request repeated after restart: %v", retry)
	}
	rpcFeature(t, restored.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "Continue from the compacted context"})
	awaitFeature(t, reopened, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	current, err = chatlog.ReadContext(ctx, reopened.kernel.Projections, session.SessionID(sid))
	if err != nil || len(current.Entries) != 3 || current.Entries[0].Kind != chatlog.EntrySummary {
		t.Fatalf("continuation lost compacted context: %+v, %v", current, err)
	}
}

func TestManualCompactionRequiresProviderAndQueuesDuringActiveTurn(t *testing.T) {
	for _, configured := range []bool{false, true} {
		t.Run(map[bool]string{false: "unconfigured", true: "active turn"}[configured], func(t *testing.T) {
			model := activityModel{entered: make(chan struct{}, 1), release: make(chan struct{})}
			options := Options{Workspace: t.TempDir()}
			if configured {
				options.Model, options.ModelID = model, "active-compact"
			}
			app, err := OpenWithOptions(t.TempDir(), options)
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
			defer server.Close()
			sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
			if configured {
				rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "Work in progress"})
				select {
				case <-model.entered:
				case <-time.After(8 * time.Second):
					t.Fatal("provider did not start")
				}
			}
			client := connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient,
				server.URL+"/twilight.agent.v1.AgentService/CompactSession", connect.WithProtoJSON())
			msg, _ := structpb.NewStruct(map[string]any{"sessionId": sid})
			response, err := client.CallUnary(context.Background(), connect.NewRequest(msg))
			if configured {
				if err != nil || response.Msg.AsMap()["compactStatus"] != "queued" {
					t.Fatalf("active turn did not queue compaction: %v, %v", response, err)
				}
				close(model.release)
				awaitFeature(t, app, sid, func(s map[string]any) bool {
					return s["status"] == "idle" && len(s["entries"].([]any)) == 3
				})
			} else if connect.CodeOf(err) != connect.CodeFailedPrecondition {
				t.Fatalf("expected an actionable precondition error, got %v", err)
			}
		})
	}
}
