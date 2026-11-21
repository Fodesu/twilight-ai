package localapp

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/sdk"
)

type toolSurfaceModel struct {
	mu    sync.Mutex
	tools []string
}

func (m *toolSurfaceModel) Generate(_ context.Context, req sdk.Request) (sdk.ModelResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, tool := range req.Tools {
		m.tools = append(m.tools, tool.Name)
	}
	return sdk.ModelResult{Text: "Read-only inspection", FinishReason: sdk.FinishReasonStop}, nil
}

func TestPermissionModesControlApprovalFeatures(t *testing.T) {
	for _, scenario := range []struct {
		name, mode, tool, args string
		approval               bool
		approved               bool
	}{
		{
			name: "approve-for-me auto-approves workspace edits", mode: string(PermissionApproveForMe),
			tool: "edit_file", args: `{"path":"hello.txt","old":"before","new":"after"}`, approved: true,
		},
		{
			name: "approve-for-me still asks before shell", mode: string(PermissionApproveForMe),
			tool: "shell", args: `{"command":"printf shell-ran > shell.txt"}`, approval: true,
		},
		{
			name: "ask mode runs shell after approval", mode: string(PermissionAsk),
			tool: "shell", args: `{"command":"printf shell-ran > shell.txt"}`, approval: true, approved: true,
		},
		{
			name: "full access auto-approves shell", mode: string(PermissionFullAccess),
			tool: "shell", args: `{"command":"printf shell-ran > shell.txt"}`, approved: true,
		},
		{
			name: "ask mode waits for edit approval", mode: string(PermissionAsk),
			tool: "edit_file", args: `{"path":"hello.txt","old":"before","new":"after"}`, approval: true,
		},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			workspace := t.TempDir()
			if err := os.WriteFile(filepath.Join(workspace, "hello.txt"), []byte("before"), 0600); err != nil {
				t.Fatal(err)
			}
			app, err := OpenWithOptions(t.TempDir(), Options{
				Workspace: workspace,
				Model:     &codingModel{tool: scenario.tool, args: scenario.args},
				ModelID:   "permission-feature-model",
			})
			if err != nil {
				t.Fatal(err)
			}
			defer app.Close()
			server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
			defer server.Close()
			sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
			rpcFeature(t, server.URL, "SetSessionSettings", map[string]any{
				"sessionId": sid, "permissionMode": scenario.mode,
			})
			rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "perform the requested action"})
			if scenario.approval {
				snapshot := awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "approval" })
				responses := snapshot["responses"].([]any)
				if len(responses) != 1 {
					t.Fatalf("pending approval count: %d", len(responses))
				}
				response := responses[0].(map[string]any)
				if _, err = app.RespondToTool(context.Background(), map[string]any{
					"sessionId": sid, "responseId": response["id"], "approved": scenario.approved,
				}); err != nil {
					t.Fatal(err)
				}
			}
			awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })
			if scenario.tool == "edit_file" {
				content, readErr := os.ReadFile(filepath.Join(workspace, "hello.txt"))
				if readErr != nil {
					t.Fatal(readErr)
				}
				expected := "before"
				if scenario.approved {
					expected = "after"
				}
				if string(content) != expected {
					t.Fatalf("edited content = %q, want %q", content, expected)
				}
			}
			if scenario.tool == "shell" {
				_, statErr := os.Stat(filepath.Join(workspace, "shell.txt"))
				if scenario.approval && !scenario.approved && !os.IsNotExist(statErr) {
					t.Fatalf("shell ran before approval was rejected: %v", statErr)
				}
				if scenario.approved && statErr != nil {
					t.Fatalf("full-access shell did not run: %v", statErr)
				}
			}
		})
	}
}

func TestReadOnlyModeHidesWriteAndShellTools(t *testing.T) {
	model := &toolSurfaceModel{}
	app, err := OpenWithOptions(t.TempDir(), Options{
		Workspace: t.TempDir(), Model: model, ModelID: "readonly-surface-model",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	settings := rpcFeature(t, server.URL, "GetSessionSettings", map[string]any{"sessionId": sid})
	if settings["permissionMode"] != string(PermissionAsk) {
		t.Fatalf("default permission mode: %v", settings["permissionMode"])
	}
	rpcFeature(t, server.URL, "SetSessionSettings", map[string]any{
		"sessionId": sid, "permissionMode": string(PermissionReadOnly),
	})
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "inspect this workspace"})
	awaitFeature(t, app, sid, func(s map[string]any) bool { return s["status"] == "idle" })

	model.mu.Lock()
	defer model.mu.Unlock()
	if len(model.tools) == 0 {
		t.Fatal("provider request did not include a tool surface")
	}
	for _, name := range model.tools {
		if name == "edit_file" || name == "shell" {
			t.Fatalf("read-only provider request exposed %q", name)
		}
	}
}
