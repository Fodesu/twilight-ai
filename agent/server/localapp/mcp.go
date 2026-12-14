package localapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"

	"github.com/felinics/twilight/agentcore/testutil/local"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/sdk"
	"github.com/google/jsonschema-go/jsonschema"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type mcpSession struct {
	session *mcp.ClientSession
}

type mcpExecutable struct {
	server     mcpSession
	name       string
	ref        turn.ToolRef
	definition sdk.ToolDefinition
	validation *jsonschema.Resolved
}

const mcpSearchResultLimit = 10

func connectMCPServer(ctx context.Context, server MCPServer) ([]local.ExecutableTool, *mcp.ClientSession, error) {
	command := exec.Command(server.Command, server.Args...)
	environment := make(map[string]string)
	for _, entry := range os.Environ() {
		key, value, ok := strings.Cut(entry, "=")
		if ok {
			environment[key] = value
		}
	}
	for key, value := range server.Env {
		environment[key] = value
	}
	environmentKeys := make([]string, 0, len(environment))
	for key := range environment {
		environmentKeys = append(environmentKeys, key)
	}
	sort.Strings(environmentKeys)
	command.Env = make([]string, 0, len(environmentKeys))
	for _, key := range environmentKeys {
		command.Env = append(command.Env, key+"="+environment[key])
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "twilight", Version: "0.1.0"}, nil)
	session, err := client.Connect(ctx, &mcp.CommandTransport{Command: command}, nil)
	if err != nil {
		return nil, nil, err
	}
	tools := make([]local.ExecutableTool, 0)
	for result, err := session.ListTools(ctx, nil); ; result, err = session.ListTools(ctx, &mcp.ListToolsParams{Cursor: result.NextCursor}) {
		if err != nil {
			_ = session.Close()
			return nil, nil, err
		}
		for _, tool := range result.Tools {
			definition, validation, schemaErr := mcpDefinition(server.Name, tool)
			if schemaErr != nil {
				_ = session.Close()
				return nil, nil, fmt.Errorf("tool %q: %w", tool.Name, schemaErr)
			}
			ref := turn.ToolRef(definition.Name)
			tools = append(tools, &mcpExecutable{server: mcpSession{session: session}, name: tool.Name, ref: ref, definition: definition, validation: validation})
		}
		if result.NextCursor == "" {
			break
		}
	}
	return tools, session, nil
}

func mcpDefinition(serverName string, tool *mcp.Tool) (sdk.ToolDefinition, *jsonschema.Resolved, error) {
	if tool.Name == "" {
		return sdk.ToolDefinition{}, nil, errors.New("MCP tool has an empty name")
	}
	raw, err := json.Marshal(tool.InputSchema)
	if err != nil {
		return sdk.ToolDefinition{}, nil, err
	}
	var schema jsonschema.Schema
	if err := json.Unmarshal(raw, &schema); err != nil {
		return sdk.ToolDefinition{}, nil, err
	}
	validation, err := schema.Resolve(nil)
	if err != nil {
		return sdk.ToolDefinition{}, nil, fmt.Errorf("unsupported input schema: %w", err)
	}
	return sdk.ToolDefinition{Name: "mcp__" + serverName + "__" + tool.Name, Description: tool.Description, Parameters: &schema}, validation, nil
}

func (t *mcpExecutable) Ref() turn.ToolRef                 { return t.ref }
func (t *mcpExecutable) Definition() sdk.ToolDefinition    { return t.definition }
func (*mcpExecutable) ResponsePolicy() turn.ResponsePolicy { return turn.ApprovalRequired }
func (*mcpExecutable) Replay() turn.ReplayPolicy           { return turn.ReplayUnknown }
func (*mcpExecutable) Placement() turn.ToolPlacement       { return turn.PlacementProcess }
func (t *mcpExecutable) ValidateArguments(args turn.CanonicalJSON) error {
	var value any
	if err := args.Decode(&value); err != nil {
		return err
	}
	return t.validation.Validate(value)
}
func (t *mcpExecutable) Execute(ctx context.Context, req local.ToolExecutionRequest) local.ToolExecutionOutcome {
	var arguments any
	if err := req.Arguments.Decode(&arguments); err != nil {
		return toolFailure(err)
	}
	result, err := t.server.session.CallTool(ctx, &mcp.CallToolParams{Name: t.name, Arguments: arguments})
	if err != nil {
		return toolFailure(err)
	}
	if result.IsError {
		return toolFailure(errors.New(mcpResultText(result)))
	}
	output, err := turn.CanonicalJSONFromValue(mcpResultText(result))
	if err != nil {
		return toolFailure(err)
	}
	return local.ToolExecutionSucceeded{Result: turn.ToolExecutionResult{Output: output}}
}

func mcpResultText(result *mcp.CallToolResult) string {
	var text []string
	for _, content := range result.Content {
		if value, ok := content.(*mcp.TextContent); ok {
			text = append(text, value.Text)
			continue
		}
		if raw, err := json.Marshal(content); err == nil {
			text = append(text, string(raw))
		}
	}
	if result.StructuredContent != nil {
		if raw, err := json.Marshal(result.StructuredContent); err == nil {
			text = append(text, string(raw))
		}
	}
	return strings.Join(text, "\n")
}

type mcpSearch struct {
	definition sdk.ToolDefinition
	tools      []*mcpExecutable
}

func newMCPToolSearch(tools []local.ExecutableTool) (local.ExecutableTool, error) {
	var schema jsonschema.Schema
	if err := json.Unmarshal([]byte(`{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}`), &schema); err != nil {
		return nil, err
	}
	searchable := make([]*mcpExecutable, 0, len(tools))
	for _, tool := range tools {
		if mcpTool, ok := tool.(*mcpExecutable); ok {
			searchable = append(searchable, mcpTool)
		}
	}
	return &mcpSearch{definition: sdk.ToolDefinition{Name: "tool_search", Description: "Search available MCP tools by name or description. Discovered tools become available on the next model step.", Parameters: &schema}, tools: searchable}, nil
}

func (*mcpSearch) Ref() turn.ToolRef                   { return "local/tool_search/v1" }
func (t *mcpSearch) Definition() sdk.ToolDefinition    { return t.definition }
func (*mcpSearch) ResponsePolicy() turn.ResponsePolicy { return turn.DirectExecution }
func (*mcpSearch) Replay() turn.ReplayPolicy           { return turn.ReplayAllowed }
func (*mcpSearch) Placement() turn.ToolPlacement       { return turn.PlacementProcess }
func (t *mcpSearch) ValidateArguments(args turn.CanonicalJSON) error {
	var request struct {
		Query string `json:"query"`
	}
	return args.Decode(&request)
}
func (t *mcpSearch) Execute(_ context.Context, req local.ToolExecutionRequest) local.ToolExecutionOutcome {
	var request struct {
		Query string `json:"query"`
	}
	if err := req.Arguments.Decode(&request); err != nil {
		return toolFailure(err)
	}
	query := strings.ToLower(strings.TrimSpace(request.Query))
	if query == "" {
		return toolFailure(errors.New("query is required"))
	}
	terms := strings.Fields(query)
	type match struct {
		Name        string `json:"name"`
		Ref         string `json:"ref"`
		Description string `json:"description"`
	}
	matches := make([]match, 0, mcpSearchResultLimit)
	for _, tool := range t.tools {
		definition := tool.Definition()
		searchable := strings.ToLower(definition.Name + " " + definition.Description)
		matched := true
		for _, term := range terms {
			matched = matched && strings.Contains(searchable, term)
		}
		if matched {
			matches = append(matches, match{Name: definition.Name, Ref: string(tool.Ref()), Description: definition.Description})
		}
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i].Name < matches[j].Name })
	if len(matches) > mcpSearchResultLimit {
		matches = matches[:mcpSearchResultLimit]
	}
	output, err := turn.CanonicalJSONFromValue(struct {
		Tools []match `json:"tools"`
	}{matches})
	if err != nil {
		return toolFailure(err)
	}
	return local.ToolExecutionSucceeded{Result: turn.ToolExecutionResult{Output: output}}
}
