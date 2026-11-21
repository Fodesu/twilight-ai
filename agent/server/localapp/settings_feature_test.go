package localapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/provider/openai/completions"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestModelSelectionOverConnectSurvivesRestart(t *testing.T) {
	type request struct {
		Model  string `json:"model"`
		Effort string `json:"reasoning_effort"`
	}
	requests := make(chan request, 16)
	release := make(chan struct{})
	defer close(release)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/models" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"data":[{"id":"fixture-base"},{"id":"fixture-other"},{"id":"fixture-other"}]}`)
			return
		}
		var req request
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		requests <- req
		if req.Model == "fixture-base" {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: {\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Selected model answered\"}}]}\n\n")
		fmt.Fprint(w, "data: {\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	t.Cleanup(provider.Close)
	options := Options{
		Workspace: t.TempDir(),
		Model:     completions.New(completions.WithAPIKey("fixture"), completions.WithBaseURL(provider.URL)).ChatModel("fixture-base"),
		ModelID:   "selection-fixture",
	}
	dataDir := t.TempDir()
	app, err := OpenWithOptions(dataDir, options)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	t.Cleanup(func() {
		server.Close()
		app.Close()
	})
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	catalog := rpcFeature(t, server.URL, "ListModels", nil)
	if len(catalog["models"].([]any)) != 2 {
		t.Fatalf("model catalog did not deduplicate IDs: %v", catalog)
	}
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "first turn"})
	select {
	case req := <-requests:
		if req.Model != "fixture-base" || req.Effort != "" {
			t.Fatalf("default provider request: %+v", req)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("default turn did not reach the provider")
	}
	// A setting changed during execution applies when a new turn starts.
	selected := rpcFeature(t, server.URL, "SetSessionSettings", map[string]any{"sessionId": sid, "model": "fixture-other", "effort": "high", "permissionMode": string(PermissionApproveForMe)})
	if selected["model"] != "fixture-other" || selected["effort"] != "high" || selected["permissionMode"] != string(PermissionApproveForMe) {
		t.Fatalf("selection: %v", selected)
	}
	release <- struct{}{}
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
	server.Close()
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenWithOptions(dataDir, options)
	if err != nil {
		t.Fatal(err)
	}
	app = reopened
	server = httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	settings := rpcFeature(t, server.URL, "GetSessionSettings", map[string]any{"sessionId": sid})
	if settings["model"] != "fixture-other" || settings["effort"] != "high" || settings["permissionMode"] != string(PermissionApproveForMe) {
		t.Fatalf("settings after restart: %v", settings)
	}
	for _, scenario := range []struct {
		name, model, effort string
	}{
		{"persisted", "fixture-other", "high"},
		{"custom-model", "fixture-custom", ""},
		{"disable-reasoning", "fixture-custom", "none"},
		{"provider-default", "fixture-custom", ""},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			if scenario.name != "persisted" {
				rpcFeature(t, server.URL, "SetSessionSettings", map[string]any{"sessionId": sid, "model": scenario.model})
				if scenario.name != "custom-model" {
					rpcFeature(t, server.URL, "SetSessionSettings", map[string]any{"sessionId": sid, "effort": scenario.effort})
				}
			}
			rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": scenario.name})
			awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
			select {
			case req := <-requests:
				if req.Model != scenario.model || req.Effort != scenario.effort {
					t.Fatalf("provider request: %+v, want %s/%s", req, scenario.model, scenario.effort)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("selected model did not reach the provider")
			}
		})
	}
	client := connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient,
		server.URL+"/twilight.agent.v1.AgentService/SetSessionSettings", connect.WithProtoJSON())
	for _, invalid := range []map[string]any{{"effort": "typo"}, {"model": ""}, {"model": "line\nbreak"}, {"permissionMode": "unrestricted"}} {
		invalid["sessionId"] = sid
		msg, _ := structpb.NewStruct(invalid)
		_, err := client.CallUnary(context.Background(), connect.NewRequest(msg))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Fatalf("invalid selection %v: %v", invalid, err)
		}
	}
}
