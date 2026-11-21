package localapp

import (
	"context"
	"errors"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/sdk"
)

// Each provider request waits for the test to advance it. This makes the
// externally visible queue order deterministic across runtime activations.
type inboxModel struct {
	requests    chan inboxCall
	failSummary bool
}

type inboxCall struct {
	request sdk.Request
	release chan struct{}
}

func (m inboxModel) Generate(ctx context.Context, request sdk.Request) (sdk.ModelResult, error) {
	call := inboxCall{request: request, release: make(chan struct{})}
	select {
	case m.requests <- call:
	case <-ctx.Done():
		return sdk.ModelResult{}, ctx.Err()
	}
	select {
	case <-call.release:
		if m.failSummary && strings.HasPrefix(request.System, "Summarize") {
			return sdk.ModelResult{}, errors.New("summary provider unavailable")
		}
		return sdk.ModelResult{Text: "Completed request", FinishReason: sdk.FinishReasonStop}, nil
	case <-ctx.Done():
		return sdk.ModelResult{}, ctx.Err()
	}
}

func (m inboxModel) next(t *testing.T) inboxCall {
	t.Helper()
	select {
	case request := <-m.requests:
		return request
	case <-time.After(8 * time.Second):
		t.Fatal("queued request did not reach the provider")
		return inboxCall{}
	}
}

func TestInboxOrdersMessagesAndCompactionOverConnect(t *testing.T) {
	for _, scenario := range []struct {
		name        string
		failSummary bool
	}{
		{"compact succeeds", false},
		{"compact fails", true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			model := inboxModel{requests: make(chan inboxCall, 8), failSummary: scenario.failSummary}
			app, err := OpenWithOptions(t.TempDir(), Options{Workspace: t.TempDir(), Model: model, ModelID: "inbox-model"})
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
			defer server.Close()
			sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
			rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "initial"})
			pending := model.next(t)
			longMessage := strings.Repeat("你好世界", 100)
			for _, request := range []struct {
				method string
				body   map[string]any
			}{
				{"SendMessage", map[string]any{"inputId": "before", "text": longMessage, "placement": "next"}},
				{"SendMessage", map[string]any{"inputId": "before", "text": longMessage, "placement": "next"}},
				{"CompactSession", map[string]any{"compactId": "barrier"}},
				{"SendMessage", map[string]any{"inputId": "after", "text": "after compact", "placement": "next"}},
			} {
				request.body["sessionId"] = sid
				rpcFeature(t, server.URL, request.method, request.body)
			}
			_, err = app.SendMessage(context.Background(), map[string]any{"sessionId": sid, "inputId": "before", "text": "changed"})
			if connect.CodeOf(err) != connect.CodeAlreadyExists {
				t.Fatalf("conflicting retry changed queued input: %v", err)
			}
			snapshot := rpcFeature(t, server.URL, "GetTranscript", map[string]any{"sessionId": sid, "includePending": false})
			queue := snapshot["inbox"].(map[string]any)
			items := queue["items"].([]any)
			if queue["total"] != float64(3) || len(items) != 3 || len(snapshot["entries"].([]any)) != 1 {
				t.Fatalf("inbox lost requests or duplicated transcript entries: %v", snapshot)
			}
			for i, expected := range []string{"before", "barrier", "after"} {
				if items[i].(map[string]any)["id"] != expected {
					t.Fatalf("inbox order: %v", items)
				}
			}
			preview := items[0].(map[string]any)["text"].(string)
			if !utf8.ValidString(preview) || utf8.RuneCountInString(preview) != 161 || !strings.HasSuffix(preview, "…") {
				t.Fatalf("queued preview is not bounded Unicode: %q", preview)
			}
			for _, expected := range []string{longMessage, "summary", "after compact"} {
				close(pending.release)
				pending = model.next(t)
				request := pending.request
				if expected == "summary" {
					if !strings.HasPrefix(request.System, "Summarize") {
						t.Fatalf("compact barrier did not execute before next input: %+v", request)
					}
					continue
				}
				message := request.Messages[len(request.Messages)-1]
				if message.Role != sdk.MessageRoleUser || message.Content[0].(sdk.TextPart).Text != expected {
					t.Fatalf("provider lost full queued prompt or ordering: %+v", request)
				}
			}
			close(pending.release)
			final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
			if final["inbox"].(map[string]any)["total"] != float64(0) {
				t.Fatalf("dispatched inputs remained in inbox: %v", final)
			}
		})
	}
}

func TestDefaultMessageSteersActiveTurnIntoNextModelCall(t *testing.T) {
	model := inboxModel{requests: make(chan inboxCall, 4)}
	app, err := OpenWithOptions(t.TempDir(), Options{Workspace: t.TempDir(), Model: model, ModelID: "inbox-model"})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "initial"})
	first := model.next(t)
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "steer into the next model call"})

	close(first.release)
	second := model.next(t)
	found := false
	for _, message := range second.request.Messages {
		if message.Role != sdk.MessageRoleUser {
			continue
		}
		for _, part := range message.Content {
			if text, ok := part.(sdk.TextPart); ok && text.Text == "steer into the next model call" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("default input was not delivered to the active Turn's next model call: %+v", second.request.Messages)
	}
	close(second.release)
	final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	if final["inbox"].(map[string]any)["total"] != float64(0) {
		t.Fatalf("steered input remained queued after delivery: %v", final["inbox"])
	}
}

func TestInboxSurvivesRestartAndCancelClearsPendingWork(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	options := Options{Workspace: t.TempDir()}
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
	input := map[string]any{"sessionId": sid, "inputId": "persisted", "text": "persist across restart"}
	if _, err := app.SendMessage(ctx, input); err != nil {
		t.Fatal(err)
	}
	before, err := app.GetTranscript(ctx, map[string]any{"sessionId": sid})
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	app, err = OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	after, err := app.GetTranscript(ctx, map[string]any{"sessionId": sid})
	if err != nil || !reflect.DeepEqual(before["inbox"], after["inbox"]) {
		t.Fatalf("inbox changed after restart: %v, %v", after, err)
	}
	if _, err := app.SendMessage(ctx, input); err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	model := inboxModel{requests: make(chan inboxCall, 8)}
	options.Model, options.ModelID = model, "inbox-model"
	app, err = OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	model.next(t)
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "cancel queued message", "placement": "next"})
	rpcFeature(t, server.URL, "CompactSession", map[string]any{"sessionId": sid, "compactId": "cancel-compact"})
	cancelled := rpcFeature(t, server.URL, "CancelTurn", map[string]any{"sessionId": sid})
	if cancelled["stopped"] != true || cancelled["withdrawn"] != float64(2) {
		t.Fatalf("cancel did not settle active and pending work: %v", cancelled)
	}
	final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	if final["inbox"].(map[string]any)["total"] != float64(0) || len(final["compactions"].([]any)) != 0 {
		t.Fatalf("cancelled requests executed: %v", final)
	}
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "continue after cancel"})
	continued := model.next(t)
	close(continued.release)
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
}

func TestInboxCancelActiveCompactionAndContinue(t *testing.T) {
	model := inboxModel{requests: make(chan inboxCall, 8)}
	app, err := OpenWithOptions(t.TempDir(), Options{Workspace: t.TempDir(), Model: model, ModelID: "inbox-model"})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "prepare context"})
	initial := model.next(t)
	close(initial.release)
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	rpcFeature(t, server.URL, "CompactSession", map[string]any{"sessionId": sid, "compactId": "cancel-active"})
	summary := model.next(t)
	if !strings.HasPrefix(summary.request.System, "Summarize") {
		t.Fatal("compaction did not reach provider")
	}
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "cancel this queued input", "placement": "next"})
	cancelled := rpcFeature(t, server.URL, "CancelTurn", map[string]any{"sessionId": sid})
	if cancelled["stopped"] != true || cancelled["withdrawn"] != float64(1) {
		t.Fatalf("active compaction was not cancelled: %v", cancelled)
	}
	close(summary.release)
	final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	if final["activity"].(map[string]any)["outcome"] != "stopped" || final["inbox"].(map[string]any)["total"] != float64(0) {
		t.Fatalf("compaction cancellation did not settle: %v", final)
	}
	if len(final["entries"].([]any)) != 2 || final["compactions"].([]any)[0].(map[string]any)["status"] != "failed" {
		t.Fatalf("cancelled compaction committed a summary: %v", final)
	}
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "continue after cancelled compaction"})
	continued := model.next(t)
	close(continued.release)
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
}
