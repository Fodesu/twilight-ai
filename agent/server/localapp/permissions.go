package localapp

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/storage"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/schema"
	"github.com/felinics/twilight/agentcore/turn/sessionstore"
)

type PermissionMode string

const (
	PermissionReadOnly     PermissionMode = "read_only"
	PermissionAsk          PermissionMode = "ask_for_approval"
	PermissionApproveForMe PermissionMode = "approve_for_me"
	PermissionFullAccess   PermissionMode = "full_access"
)

func parsePermissionMode(value string) (PermissionMode, bool) {
	mode := PermissionMode(value)
	switch mode {
	case PermissionReadOnly, PermissionAsk, PermissionApproveForMe, PermissionFullAccess:
		return mode, true
	default:
		return "", false
	}
}

func effectivePermissionMode(value storage.SessionSettings) PermissionMode {
	mode, ok := parsePermissionMode(value.PermissionMode)
	if !ok {
		return PermissionAsk
	}
	return mode
}

func (mode PermissionMode) autoApproves(tool turn.ToolRef) bool {
	switch tool {
	case "local/edit_file/v1":
		return mode == PermissionApproveForMe || mode == PermissionFullAccess
	case "local/shell/v1":
		return mode == PermissionFullAccess
	default:
		return false
	}
}

func (mode PermissionMode) denies(policy turn.ResponsePolicy) bool {
	return mode == PermissionReadOnly && policy == turn.ApprovalRequired
}

func (mode PermissionMode) systemInstruction() string {
	switch mode {
	case PermissionReadOnly:
		return "\nPermission mode: read only. Inspect and search only. Do not edit files or run shell commands."
	case PermissionAsk:
		return "\nPermission mode: ask for approval before file edits and shell commands."
	case PermissionApproveForMe:
		return "\nPermission mode: workspace file edits are approved automatically. Ask before every shell command."
	case PermissionFullAccess:
		return "\nPermission mode: file edits and shell commands are approved automatically. Shell commands run with the daemon user's operating-system permissions."
	default:
		return ""
	}
}

func (a *App) permissionModeForTurn(ctx context.Context, sid session.SessionID, turnID turn.TurnID) (PermissionMode, error) {
	value, _, err := a.kernel.Projections.Load(ctx, sid, sessionstore.MachineProjectionID, sessionstore.MachineProjection.Version)
	if err != nil {
		return "", err
	}
	machine, ok := value.(sessionstore.Machine)
	if !ok {
		return "", errors.New("permission mode: invalid turn machine projection")
	}
	state, ok := machine.Active[turnID]
	if !ok || a.execution == nil {
		return PermissionAsk, nil
	}
	selection, err := a.execution.Presets.Resolve(state.Preset)
	if err != nil {
		return "", err
	}
	model, ok := strings.CutPrefix(string(selection.Model), string(a.baseModel)+"/")
	if !ok {
		return PermissionAsk, nil
	}
	raw, err := base64PermissionSettings(model)
	if err != nil {
		return "", err
	}
	mode, ok := parsePermissionMode(raw.PermissionMode)
	if !ok {
		return PermissionAsk, nil
	}
	return mode, nil
}

func base64PermissionSettings(value string) (storage.SessionSettings, error) {
	var settings storage.SessionSettings
	decoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return settings, err
	}
	err = json.Unmarshal(decoded, &settings)
	return settings, err
}

func (a *App) pendingToolResponse(ctx context.Context, actor *activation, responseID string) (turn.ResponseRequest, turn.ResponsePolicy, bool, error) {
	value, _, err := actor.writer.Projections().Load(ctx, actor.writer.SessionID(), sessionstore.MachineProjectionID, sessionstore.MachineProjection.Version)
	if err != nil {
		return turn.ResponseRequest{}, turn.ResponsePolicy(0), false, err
	}
	machine, ok := value.(sessionstore.Machine)
	if !ok {
		return turn.ResponseRequest{}, turn.ResponsePolicy(0), false, errors.New("permission mode: invalid turn machine projection")
	}
	for _, state := range machine.Active {
		step, ok := state.Current.(turn.ToolStep)
		if !ok {
			continue
		}
		for _, call := range step.Calls {
			if call.Status == turn.ToolWaiting && call.Waiting != nil && string(call.Waiting.ID) == responseID {
				return *call.Waiting, call.Policy, true, nil
			}
		}
	}
	return turn.ResponseRequest{}, turn.ResponsePolicy(0), false, nil
}

func (a *App) autoResolveApprovals(ctx context.Context, actor *activation) (int, error) {
	value, _, err := actor.writer.Projections().Load(ctx, actor.writer.SessionID(), sessionstore.MachineProjectionID, sessionstore.MachineProjection.Version)
	if err != nil {
		return 0, err
	}
	machine, ok := value.(sessionstore.Machine)
	if !ok {
		return 0, errors.New("permission mode: invalid turn machine projection")
	}
	resolved := 0
	for turnID, state := range machine.Active {
		step, ok := state.Current.(turn.ToolStep)
		if !ok {
			continue
		}
		mode, err := a.permissionModeForTurn(ctx, actor.writer.SessionID(), turnID)
		if err != nil {
			return resolved, err
		}
		for _, call := range step.Calls {
			if call.Status != turn.ToolWaiting || call.Waiting == nil {
				continue
			}
			approved := mode.autoApproves(call.ToolRef)
			if !approved && !mode.denies(call.Policy) {
				continue
			}
			if err := a.commitToolResponse(ctx, actor, *call.Waiting, approved); err != nil {
				return resolved, err
			}
			resolved++
		}
	}
	return resolved, nil
}

func (a *App) commitToolResponse(ctx context.Context, actor *activation, response turn.ResponseRequest, approved bool) error {
	decision := turn.ResponseDecisionRejected
	reason := "rejected by user"
	if approved {
		decision = turn.ResponseDecisionApproved
		reason = ""
	}
	digest, err := schema.Canonical().DigestToolResponseDecision(response.Kind, decision, reason)
	if err != nil {
		return err
	}
	var command turn.AgentCommand = turn.RejectToolCall{StepID: response.StepID, CallID: response.CallID, ResponseID: response.ID, ResponseDigest: digest, Reason: reason}
	if approved {
		command = turn.ApproveToolCall{StepID: response.StepID, CallID: response.CallID, ResponseID: response.ID, ResponseDigest: digest}
	}
	_, err = a.kernel.Turns.Respond(ctx, actor.writer, response, command)
	return err
}

func approvalDeniedError() error {
	return connect.NewError(connect.CodeFailedPrecondition, errors.New("read-only mode blocks this tool"))
}
