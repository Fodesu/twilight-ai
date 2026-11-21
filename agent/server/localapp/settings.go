package localapp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/storage"
	"github.com/felinics/twilight/agentcore/preset"
	coreruntime "github.com/felinics/twilight/agentcore/runtime"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/testutil/local"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/sdk"
)

// modelCatalog resolves a durable model identity and frozen session settings.
type modelCatalog struct {
	fallback  *local.Catalog
	base      turn.ModelRef
	defaultID string
	model     *sdk.Model
}

func (c modelCatalog) ResolveModel(ref turn.ModelRef) (local.ModelInvoker, error) {
	if ref == c.base {
		return c.fallback.ResolveModel(ref)
	}
	suffix, ok := strings.CutPrefix(string(ref), string(c.base)+"/")
	if !ok {
		return nil, errors.New("model belongs to an unavailable provider connection")
	}
	raw, err := base64.RawURLEncoding.DecodeString(suffix)
	if err != nil {
		return nil, err
	}
	var selection storage.SessionSettings
	if err = json.Unmarshal(raw, &selection); err != nil {
		return nil, err
	}
	if c.model == nil {
		if selection.Model != c.defaultID || selection.Effort != "" {
			return nil, errors.New("model belongs to an unavailable provider connection")
		}
		return c.fallback.ResolveModel(c.base)
	}
	model := *c.model
	model.ID = selection.Model
	return effortModel{model: &model, effort: selection.Effort}, nil
}

type effortModel struct {
	model  *sdk.Model
	effort string
}

func (m effortModel) request(req sdk.Request) sdk.Request {
	req.Model = ""
	if m.effort != "" {
		req.ReasoningEffort = &m.effort
	}
	return req
}
func (m effortModel) Generate(ctx context.Context, req sdk.Request) (sdk.ModelResult, error) {
	return m.model.Generate(ctx, m.request(req))
}
func (m effortModel) Stream(ctx context.Context, req sdk.Request) (sdk.ModelStream, error) {
	return m.model.Stream(ctx, m.request(req))
}

func (a *App) GetSessionSettings(ctx context.Context, req map[string]any) (map[string]any, error) {
	sid := session.SessionID(stringField(req, "sessionId"))
	if _, err := a.store.Record(ctx, sid); err != nil {
		return nil, err
	}
	value, err := a.settings.Get(ctx, sid)
	if err != nil {
		return nil, err
	}
	if value.Model == "" {
		value.Model = a.defaultModel
	}
	value.PermissionMode = string(effectivePermissionMode(value))
	return a.settingsValue(value), nil
}
func (a *App) settingsValue(value storage.SessionSettings) map[string]any {
	return map[string]any{"model": value.Model, "effort": value.Effort, "permissionMode": string(effectivePermissionMode(value)), "provider": a.providerName, "configurable": a.providerModel != nil}
}
func (a *App) ListModels(ctx context.Context, _ map[string]any) (map[string]any, error) {
	if a.providerModel == nil {
		return map[string]any{"models": []any{}, "warning": "Configure a provider model on agentd to select models."}, nil
	}
	return a.listProviderModels(ctx)
}
func (a *App) SetSessionSettings(ctx context.Context, req map[string]any) (map[string]any, error) {
	_, hasModel := req["model"]
	_, hasEffort := req["effort"]
	if a.providerModel == nil && (hasModel || hasEffort) {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("provider does not support model selection"))
	}
	actor, err := a.activate(ctx, session.SessionID(stringField(req, "sessionId")))
	if err != nil {
		return nil, err
	}
	actor.mu.Lock()
	defer actor.mu.Unlock()
	value, err := a.settings.Get(ctx, actor.writer.SessionID())
	if err != nil {
		return nil, err
	}
	if value.Model == "" {
		value.Model = a.defaultModel
	}
	if value.PermissionMode == "" {
		value.PermissionMode = string(PermissionAsk)
	}
	if model, exists := req["model"]; exists {
		id, ok := model.(string)
		if !ok || strings.TrimSpace(id) == "" || len(id) > 256 || strings.ContainsAny(id, "\r\n\x00") {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("model must be a non-empty model ID up to 256 bytes"))
		}
		if value.Model != id {
			value.Effort = ""
		}
		value.Model = id
	}
	if effort, exists := req["effort"]; exists {
		level, ok := effort.(string)
		if !ok || !slices.Contains([]string{"", "none", "minimal", "low", "medium", "high", "xhigh", "max"}, level) {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unknown reasoning effort"))
		}
		value.Effort = level
	}
	if mode, exists := req["permissionMode"]; exists {
		name, ok := mode.(string)
		parsed, valid := parsePermissionMode(name)
		if !ok || !valid {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("unknown permission mode"))
		}
		value.PermissionMode = string(parsed)
	}
	runtime, err := a.runtimeFor(actor, value)
	if err != nil {
		return nil, err
	}
	if err = a.settings.Put(ctx, actor.writer.SessionID(), value); err != nil {
		return nil, err
	}
	actor.runtime = runtime
	a.sessionVersion.Add(1)
	return a.settingsValue(value), nil
}
func (a *App) runtimeFor(actor *activation, value storage.SessionSettings) (*coreruntime.SessionRuntime, error) {
	ref, err := a.presetFor(value)
	if err != nil {
		return nil, err
	}
	return coreruntime.New(coreruntime.Config{Writer: actor.writer, Driver: a.execution.Driver, Turns: a.kernel.Turns, Chatlog: a.kernel.Chatlog, Preset: ref})
}

func (a *App) presetFor(value storage.SessionSettings) (preset.PresetRef, error) {
	model := value.Model
	if model == "" {
		model = a.defaultModel
	}
	mode := effectivePermissionMode(value)
	if model == a.defaultModel && value.Effort == "" && mode == PermissionAsk {
		return a.preset, nil
	}
	p, err := a.execution.Presets.Resolve(a.preset)
	if err != nil {
		return preset.PresetRef{}, err
	}
	selection := storage.SessionSettings{
		Model: model, Effort: value.Effort, PermissionMode: string(mode),
	}
	raw, err := json.Marshal(selection)
	if err != nil {
		return preset.PresetRef{}, err
	}
	p.Model = turn.ModelRef(string(p.Model) + "/" + base64.RawURLEncoding.EncodeToString(raw))
	p.SystemPrompt += mode.systemInstruction()
	if mode == PermissionReadOnly {
		p.Tools = slices.DeleteFunc(p.Tools, func(tool preset.ToolContract) bool {
			return tool.Ref == "local/edit_file/v1" || tool.Ref == "local/shell/v1"
		})
	}
	return a.execution.Presets.Register("local", p)
}
