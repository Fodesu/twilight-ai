package localapp

import (
	"context"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/felinics/twilight/agentcore/testutil/sdkconv"
	"github.com/felinics/twilight/sdk"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const mcpFixtureEnv = "TWILIGHT_MCP_FIXTURE"

func TestMCPServerFixture(t *testing.T) {
	if os.Getenv(mcpFixtureEnv) != "1" {
		return
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "fixture", Version: "1"}, nil)
	mcp.AddTool(server, &mcp.Tool{Name: "lookup", Description: "Look up a fixture record"}, func(_ context.Context, _ *mcp.CallToolRequest, args struct {
		Key string `json:"key"`
	}) (*mcp.CallToolResult, any, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "record:" + args.Key}}}, nil, nil
	})
	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		t.Fatal(err)
	}
}

type mcpDisclosureModel struct {
	mu             sync.Mutex
	calls          int
	initialTools   []string
	disclosed      []string
	toolResultSeen bool
}

func (m *mcpDisclosureModel) Generate(_ context.Context, req sdk.Request) (sdk.ModelResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	tools := make([]string, len(req.Tools))
	for i, tool := range req.Tools {
		tools[i] = tool.Name
	}
	switch m.calls {
	case 1:
		m.initialTools = tools
		return sdk.ModelResult{FinishReason: sdk.FinishReasonToolCalls, ToolCalls: []sdk.ToolCall{{ToolCallID: "discover", ToolName: "tool_search", Input: sdk.ParseToolArguments(`{"query":"fixture record lookup"}`)}}}, nil
	case 2:
		m.disclosed = tools
		if !strings.Contains(strings.Join(tools, ","), "mcp__fixture__lookup") {
			return sdk.ModelResult{}, fmt.Errorf("MCP schema was not disclosed in request tools %v", tools)
		}
		return sdk.ModelResult{FinishReason: sdk.FinishReasonToolCalls, ToolCalls: []sdk.ToolCall{{ToolCallID: "lookup", ToolName: "mcp__fixture__lookup", Input: sdk.ParseToolArguments(`{"key":"alpha"}`)}}}, nil
	default:
		for _, message := range req.Messages {
			for _, part := range message.Content {
				if result, ok := part.(sdk.ToolResultPart); ok && strings.Contains(result.Result.String(), "record:alpha") {
					m.toolResultSeen = true
				}
			}
		}
		return sdk.ModelResult{Text: "MCP lookup complete", FinishReason: sdk.FinishReasonStop}, nil
	}
}

func TestMCPToolsAreDisclosedBySearchAndExecutedThroughApproval(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	model := &mcpDisclosureModel{}
	app, err := OpenWithOptions(t.TempDir(), Options{
		Workspace: t.TempDir(), Model: model, ModelID: "mcp-disclosure-feature",
		MCPServers: []MCPServer{{Name: "fixture", Command: executable, Args: []string{"-test.run=^TestMCPServerFixture$"}, Env: map[string]string{mcpFixtureEnv: "1"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	presetValue, err := app.execution.Presets.Resolve(app.preset)
	if err != nil {
		t.Fatal(err)
	}
	for _, contract := range presetValue.Tools {
		if contract.Definition.Name != "mcp__fixture__lookup" {
			continue
		}
		listed, listErr := app.mcpSessions[0].ListTools(context.Background(), nil)
		if listErr != nil {
			t.Fatal(listErr)
		}
		definition, _, definitionErr := mcpDefinition("fixture", listed.Tools[0])
		if definitionErr != nil {
			t.Fatal(definitionErr)
		}
		frozen, freezeErr := sdkconv.FreezeToolDefinition(definition)
		if freezeErr != nil {
			t.Fatal(freezeErr)
		}
		if !reflect.DeepEqual(contract.Definition, frozen) {
			t.Fatalf("preset MCP definition differs from executable definition\npreset: %#v\nexecutor: %#v", contract.Definition, frozen)
		}
	}
	created, err := app.CreateSession(context.Background(), map[string]any{})
	if err != nil {
		t.Fatal(err)
	}
	sid := created["sessionId"].(string)
	if _, err := app.SendMessage(context.Background(), map[string]any{"sessionId": sid, "text": "find alpha"}); err != nil {
		t.Fatal(err)
	}
	snapshot := awaitFeature(t, app, sid, func(value map[string]any) bool { return value["status"] == "approval" })
	model.mu.Lock()
	initial := strings.Join(model.initialTools, ",")
	disclosed := strings.Join(model.disclosed, ",")
	model.mu.Unlock()
	if strings.Contains(initial, "mcp__fixture__lookup") || !strings.Contains(initial, "tool_search") {
		t.Fatalf("first request tools = %q", initial)
	}
	if !strings.Contains(disclosed, "mcp__fixture__lookup") {
		t.Fatalf("discovered tool absent from next request: %q", disclosed)
	}
	responses := snapshot["responses"].([]any)
	response := responses[0].(map[string]any)
	if _, err := app.RespondToTool(context.Background(), map[string]any{"sessionId": sid, "responseId": response["id"], "approved": true}); err != nil {
		t.Fatal(err)
	}
	final := awaitFeature(t, app, sid, func(value map[string]any) bool { return value["status"] == "idle" })
	if final["error"] != "" {
		t.Fatalf("MCP call failed: %v", final["error"])
	}
	model.mu.Lock()
	resultSeen := model.toolResultSeen
	model.mu.Unlock()
	if !resultSeen {
		t.Fatal("MCP result was not returned to the model")
	}
}
