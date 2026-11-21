package localapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	agentv1 "github.com/felinics/twilight/agent/gen/twilight/agent/v1"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/provider/openai/completions"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestSessionTitlesOverConnect(t *testing.T) {
	var mode atomic.Int32
	var calls atomic.Int32
	started, release := make(chan struct{}, 1), make(chan struct{})
	defer close(release)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req["stream"] == true {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Done\"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
			return
		}
		calls.Add(1)
		if req["model"] != "fixture-selected" || req["tools"] != nil {
			t.Errorf("title generation used unexpected model or tools: %v", req)
		}
		text := "构建本地 Rust 终端"
		switch mode.Load() {
		case 1:
			http.Error(w, "provider unavailable", http.StatusBadGateway)
			return
		case 2:
			started <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		case 3:
			text = ""
		case 4:
			text = strings.Repeat("中", 100)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{
			"index": 0, "finish_reason": "stop", "message": map[string]any{"role": "assistant", "content": text},
		}}})
	}))
	t.Cleanup(provider.Close)
	workspace, dataDir := t.TempDir(), t.TempDir()
	canonicalWorkspace, err := filepath.EvalSymlinks(workspace)
	if err != nil {
		t.Fatal(err)
	}
	options := Options{Workspace: workspace, ModelID: "title-fixture", Model: completions.New(completions.WithAPIKey("fixture"), completions.WithBaseURL(provider.URL)).ChatModel("fixture-base")}
	app, err := OpenWithOptions(dataDir, options)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	t.Cleanup(func() { server.Close(); app.Close() })
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	request := map[string]any{"sessionId": sid}
	if status := rpcFeature(t, server.URL, "GetStatus", nil); status["workspace"] != canonicalWorkspace {
		t.Fatalf("workspace: %v", status)
	}
	rpcFeature(t, server.URL, "SetSessionSettings", map[string]any{"sessionId": sid, "model": "fixture-selected", "effort": "high"})
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "实现本地 agent，优化终端界面"})
	before := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	for _, scenario := range []struct {
		name    string
		mode    int32
		want    string
		warning bool
	}{
		{"generated", 0, "构建本地 Rust 终端", false},
		{"provider-error", 1, "实现本地 agent，优化终端界面", true},
		{"empty-response", 3, "实现本地 agent，优化终端界面", true},
		{"bounded-unicode", 4, strings.Repeat("中", 47) + "…", false},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			mode.Store(scenario.mode)
			result := rpcFeature(t, server.URL, "GenerateSessionTitle", map[string]any{"sessionId": sid, "force": true})
			if result["title"] != scenario.want || (result["warning"] != nil) != scenario.warning {
				t.Fatalf("title result: %v", result)
			}
			snapshot := rpcFeature(t, server.URL, "GetTranscript", request)
			if snapshot["title"] != scenario.want || snapshot["revision"] != before["revision"] || len(snapshot["entries"].([]any)) != len(before["entries"].([]any)) {
				t.Fatalf("title changed agent history: %v", snapshot)
			}
		})
	}
	count := calls.Load()
	rpcFeature(t, server.URL, "GenerateSessionTitle", request)
	if calls.Load() != count {
		t.Fatal("automatic generation repeated for a named session")
	}

	// A slow provider reply must preserve a newer manual title.
	mode.Store(2)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient, server.URL+"/twilight.agent.v1.AgentService/GenerateSessionTitle", connect.WithProtoJSON())
	msg, _ := structpb.NewStruct(map[string]any{"sessionId": sid, "force": true})
	done := make(chan error, 1)
	go func() {
		_, err := client.CallUnary(ctx, connect.NewRequest(msg))
		done <- err
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("title generation did not start")
	}
	rpcFeature(t, server.URL, "SetSessionTitle", map[string]any{"sessionId": sid, "title": "手动设定的标题"})
	release <- struct{}{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	server.Close()
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	app, err = OpenWithOptions(dataDir, options)
	if err != nil {
		t.Fatal(err)
	}
	server = httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	snapshot := rpcFeature(t, server.URL, "GetTranscript", request)
	if snapshot["title"] != "手动设定的标题" {
		t.Fatalf("manual title after restart: %v", snapshot)
	}
	listed := rpcFeature(t, server.URL, "ListSessions", nil)["sessions"].([]any)
	if listed[0].(map[string]any)["title"] != "手动设定的标题" {
		t.Fatalf("session list omitted the saved title: %v", listed)
	}

	// Idle watchers receive title-only changes without new chat events.
	watchClient := connect.NewClient[agentv1.WatchSessionRequest, agentv1.WatchSessionResponse](http.DefaultClient, server.URL+"/twilight.agent.v1.AgentService/WatchSession", connect.WithProtoJSON())
	stream, err := watchClient.CallServerStream(ctx, connect.NewRequest(&agentv1.WatchSessionRequest{SessionId: sid}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() {
		t.Fatalf("initial watch: %v", stream.Err())
	}
	rpcFeature(t, server.URL, "SetSessionTitle", map[string]any{"sessionId": sid, "title": "Watch 更新"})
	if !stream.Receive() {
		t.Fatalf("title-only watch update: %v", stream.Err())
	}
	if stream.Msg().Snapshot.Title != "Watch 更新" {
		t.Fatalf("title-only watch update: %v", stream.Err())
	}
}

func TestSessionTitleValidationAndProviderlessFallback(t *testing.T) {
	app, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	for _, scenario := range []struct {
		method string
		fields map[string]any
		code   connect.Code
	}{
		{"GenerateSessionTitle", nil, connect.CodeFailedPrecondition},
		{"SetSessionTitle", map[string]any{"title": " \n\t "}, connect.CodeInvalidArgument},
		{"SetSessionTitle", map[string]any{"title": strings.Repeat("中", 121)}, connect.CodeInvalidArgument},
	} {
		req := map[string]any{"sessionId": sid}
		for k, v := range scenario.fields {
			req[k] = v
		}
		msg, _ := structpb.NewStruct(req)
		client := connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient, server.URL+"/twilight.agent.v1.AgentService/"+scenario.method, connect.WithProtoJSON())
		_, err := client.CallUnary(context.Background(), connect.NewRequest(msg))
		if connect.CodeOf(err) != scenario.code {
			t.Fatalf("%s validation: %v", scenario.method, err)
		}
	}
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "本地\n会话标题"})
	result := rpcFeature(t, server.URL, "GenerateSessionTitle", map[string]any{"sessionId": sid})
	if result["title"] != "本地 会话标题" || result["warning"] != nil {
		t.Fatalf("providerless fallback: %v", result)
	}
}
