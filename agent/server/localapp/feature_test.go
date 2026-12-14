package localapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	agentv1 "github.com/felinics/twilight/agent/gen/twilight/agent/v1"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/sdk"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

type codingModel struct {
	mu    sync.Mutex
	calls int
	tool  string
	args  string
	block bool
}

type steerReplayModel struct {
	mu       sync.Mutex
	calls    int
	sequence bool
}

func (m *steerReplayModel) Generate(_ context.Context, req sdk.Request) (sdk.ModelResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	if m.calls == 1 {
		return sdk.ModelResult{
			FinishReason: sdk.FinishReasonToolCalls,
			ToolCalls: []sdk.ToolCall{{
				ToolCallID: "steer-tool-call",
				ToolName:   "edit_file",
				Input:      sdk.ParseToolArguments(`{"path":"hello.txt","old":"before","new":"after"}`),
			}},
		}, nil
	}
	toolResult, steer := -1, -1
	for i, message := range req.Messages {
		for _, part := range message.Content {
			switch value := part.(type) {
			case sdk.ToolResultPart:
				if value.ToolCallID == "steer-tool-call" {
					toolResult = i
				}
			case sdk.TextPart:
				if message.Role == sdk.MessageRoleUser && value.Text == "hhh" {
					steer = i
				}
			}
		}
	}
	m.sequence = toolResult >= 0 && steer > toolResult
	return sdk.ModelResult{Text: "Steer received", FinishReason: sdk.FinishReasonStop}, nil
}

func TestSteerDuringToolCallKeepsProviderReplayOrder(t *testing.T) {
	workspace := t.TempDir()
	if err := os.WriteFile(filepath.Join(workspace, "hello.txt"), []byte("before"), 0600); err != nil {
		t.Fatal(err)
	}
	model := &steerReplayModel{}
	app, err := OpenWithOptions(t.TempDir(), Options{Workspace: workspace, Model: model, ModelID: "steer-replay-model"})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "edit hello.txt"})
	snapshot := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "approval" })
	response := snapshot["responses"].([]any)[0].(map[string]any)
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "hhh", "placement": "steer"})
	if _, err := app.RespondToTool(context.Background(), map[string]any{
		"sessionId": sid, "responseId": response["id"], "approved": true,
	}); err != nil {
		t.Fatal(err)
	}
	final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	if final["error"] != "" {
		t.Fatalf("steer turn failed: %v", final["error"])
	}
	if !model.sequence {
		t.Fatal("provider replay did not place the tool result before the steering input")
	}
	entries := final["entries"].([]any)
	if entries[len(entries)-1].(map[string]any)["text"] != "Steer received" {
		t.Fatalf("final transcript: %v", entries)
	}
}

func (m *codingModel) Generate(ctx context.Context, req sdk.Request) (sdk.ModelResult, error) {
	m.mu.Lock()
	m.calls++
	n := m.calls
	m.mu.Unlock()
	if m.block {
		<-ctx.Done()
		return sdk.ModelResult{}, ctx.Err()
	}
	if n == 1 {
		return sdk.ModelResult{FinishReason: sdk.FinishReasonToolCalls, ToolCalls: []sdk.ToolCall{{ToolCallID: "provider-call", ToolName: m.tool, Input: sdk.ParseToolArguments(m.args)}}}, nil
	}
	found := false
	for _, message := range req.Messages {
		for _, part := range message.Content {
			if result, ok := part.(sdk.ToolResultPart); ok && result.ToolCallID == "provider-call" {
				found = true
			}
		}
	}
	if !found {
		return sdk.ModelResult{}, fmt.Errorf("tool result was missing from provider context")
	}
	return sdk.ModelResult{Text: "Completed inspection", FinishReason: sdk.FinishReasonStop}, nil
}
func rpcFeature(t *testing.T, url, method string, req map[string]any) map[string]any {
	t.Helper()
	client := connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient, url+"/twilight.agent.v1.AgentService/"+method, connect.WithProtoJSON())
	msg, err := structpb.NewStruct(req)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.CallUnary(context.Background(), connect.NewRequest(msg))
	if err != nil {
		t.Fatal(err)
	}
	return response.Msg.AsMap()
}
func watchFeatureMap(t *testing.T, event *agentv1.WatchSessionResponse) map[string]any {
	t.Helper()
	var message proto.Message
	switch event.Type {
	case "snapshot":
		message = event.Snapshot
	case "progress":
		message = event.Progress
	default:
		t.Fatalf("unknown WatchSession event type %q", event.Type)
	}
	raw, err := protojson.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]any
	if err := json.Unmarshal(raw, &value); err != nil {
		t.Fatal(err)
	}
	value["type"] = event.Type
	return value
}
func awaitFeature(t *testing.T, app *App, sid string, predicate func(map[string]any) bool) map[string]any {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	var snapshot map[string]any
	for time.Now().Before(deadline) {
		var err error
		snapshot, err = app.GetTranscript(context.Background(), map[string]any{"sessionId": sid})
		if err != nil {
			t.Fatal(err)
		}
		if predicate(snapshot) {
			return snapshot
		}
		if snapshot["status"] == "error" {
			t.Fatalf("agent failed: %v", snapshot)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("agent did not reach expected state: %v", snapshot)
	return nil
}
func TestCodingWorkflowOverConnect(t *testing.T) {
	for _, scenario := range []struct {
		name, tool, args string
		approval         bool
		approved         bool
	}{
		{"read", "read_file", `{"path":"hello.txt"}`, false, false},
		{"edit-approved", "edit_file", `{"path":"hello.txt","old":"before","new":"after"}`, true, true},
		{"edit-rejected", "edit_file", `{"path":"hello.txt","old":"before","new":"after"}`, true, false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			workspace := t.TempDir()
			if err := os.WriteFile(filepath.Join(workspace, "hello.txt"), []byte("before"), 0600); err != nil {
				t.Fatal(err)
			}
			model := &codingModel{tool: scenario.tool, args: scenario.args}
			app, err := OpenWithOptions(t.TempDir(), Options{Workspace: workspace, Model: model, ModelID: "feature-model"})
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
			defer server.Close()
			sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
			req := map[string]any{"sessionId": sid, "text": "inspect hello.txt", "inputId": "retry-stable"}
			rpcFeature(t, server.URL, "SendMessage", req)
			rpcFeature(t, server.URL, "SendMessage", req)
			if scenario.approval {
				snapshot := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "approval" })
				activity := snapshot["activity"].(map[string]any)
				if activity["phase"] != "tools" || activity["completedAtUnixMilli"] != nil || activity["toolNames"].([]any)[0] != "edit_file" {
					t.Fatalf("approval activity: %v", activity)
				}
				raw, _ := os.ReadFile(filepath.Join(workspace, "hello.txt"))
				if string(raw) != "before" {
					t.Fatal("write executed before approval")
				}
				response := snapshot["responses"].([]any)[0].(map[string]any)
				rpcFeature(t, server.URL, "RespondToTool", map[string]any{"sessionId": sid, "responseId": response["id"], "approved": scenario.approved})
			}
			snapshot := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" && len(s["entries"].([]any)) >= 4 })
			entries := snapshot["entries"].([]any)
			if entries[len(entries)-1].(map[string]any)["text"] != "Completed inspection" {
				t.Fatalf("transcript: %v", entries)
			}
			call := entries[1].(map[string]any)["calls"].([]any)[0].(map[string]any)
			result := entries[2].(map[string]any)
			if call["callId"] == "" || result["callId"] != call["callId"] {
				t.Fatalf("tool result lost call identity: %v", entries)
			}
			if len(entries) != 4 {
				t.Fatalf("idempotent input produced %d entries", len(entries))
			}
			raw, _ := os.ReadFile(filepath.Join(workspace, "hello.txt"))
			expected := "before"
			if scenario.approved {
				expected = "after"
			}
			if string(raw) != expected {
				t.Fatalf("file = %q", raw)
			}
		})
	}
}
func TestCancelRunningProvider(t *testing.T) {
	app, err := OpenWithOptions(t.TempDir(), Options{Workspace: t.TempDir(), Model: &codingModel{block: true}, ModelID: "blocking-model"})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	ctx := context.Background()
	created, _ := app.CreateSession(ctx, nil)
	sid := created["sessionId"].(string)
	if _, err := app.SendMessage(ctx, map[string]any{"sessionId": sid, "text": "wait"}); err != nil {
		t.Fatal(err)
	}
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "running" })
	if _, err := app.CancelTurn(ctx, map[string]any{"sessionId": sid}); err != nil {
		t.Fatal(err)
	}
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
}
func TestPendingApprovalSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	data := t.TempDir()
	workspace := t.TempDir()
	model := &codingModel{tool: "edit_file", args: `{"path":"created.txt","old":"","new":"saved"}`}
	options := Options{Workspace: workspace, Model: model, ModelID: "persistent-model"}
	app, err := OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	created, _ := app.CreateSession(ctx, nil)
	sid := created["sessionId"].(string)
	if _, err = app.SendMessage(ctx, map[string]any{"sessionId": sid, "text": "create a file"}); err != nil {
		t.Fatal(err)
	}
	snapshot := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "approval" })
	started := snapshot["activity"].(map[string]any)["startedAtUnixMilli"]
	response := snapshot["responses"].([]any)[0].(map[string]any)
	if err = app.Close(); err != nil {
		t.Fatal(err)
	}
	// The same provider identity resolves the old frozen preset.
	app, err = OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	restored, err := app.GetTranscript(ctx, map[string]any{"sessionId": sid})
	if err != nil || restored["activity"].(map[string]any)["startedAtUnixMilli"] != started {
		t.Fatalf("approval restart lost start time: %v, %v", restored, err)
	}
	if _, err = app.RespondToTool(ctx, map[string]any{"sessionId": sid, "responseId": response["id"], "approved": true}); err != nil {
		t.Fatal(err)
	}
	final := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	if final["activity"].(map[string]any)["startedAtUnixMilli"] != started {
		t.Fatalf("approval time excluded from duration: %v", final)
	}
	raw, err := os.ReadFile(filepath.Join(workspace, "created.txt"))
	if err != nil || string(raw) != "saved" {
		t.Fatalf("file %q, %v", raw, err)
	}
	encoded, _ := json.Marshal(final)
	if !strings.Contains(string(encoded), "Completed inspection") {
		t.Fatalf("final = %s", encoded)
	}
}

func TestLargeTranscriptResumesThroughBoundedConnectPages(t *testing.T) {
	app, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	const count = 24
	text := strings.Repeat("large input ", 18000)
	for i := 0; i < count; i++ {
		rpcFeature(t, server.URL, "SendMessage", map[string]any{
			"sessionId": sid, "text": text, "inputId": fmt.Sprintf("large-%d", i),
		})
	}
	// Race instrumentation substantially increases large JSON folding cost.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := connect.NewClient[agentv1.WatchSessionRequest, agentv1.WatchSessionResponse](http.DefaultClient,
		server.URL+"/twilight.agent.v1.AgentService/WatchSession", connect.WithProtoJSON())
	stream, err := client.CallServerStream(ctx, connect.NewRequest(&agentv1.WatchSessionRequest{SessionId: sid}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	seen := make(map[string]bool)
	pages := 0
	for stream.Receive() {
		snapshot := watchFeatureMap(t, stream.Msg())
		if snapshot["type"] != "snapshot" {
			continue
		}
		pages++
		raw, err := json.Marshal(snapshot)
		if err != nil || len(raw) > transcriptByteLimit+4096 {
			t.Fatalf("stream page exceeds byte budget: size=%d err=%v", len(raw), err)
		}
		for _, item := range snapshot["entries"].([]any) {
			entry := item.(map[string]any)
			id := entry["id"].(string)
			if seen[id] || entry["text"] != text {
				t.Fatalf("duplicate or damaged entry %s", id)
			}
			seen[id] = true
		}
		if snapshot["hasMore"] != true {
			break
		}
	}
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	if len(seen) != count || pages < 2 {
		t.Fatalf("recovered %d entries in %d pages", len(seen), pages)
	}
}
