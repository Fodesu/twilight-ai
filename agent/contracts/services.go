package contracts

import (
	"context"

	commonv1 "github.com/felinics/twilight/agent/gen/twilight/agent/common/v1"
	effectv1 "github.com/felinics/twilight/agent/gen/twilight/agent/effect/v1"
	machinev1 "github.com/felinics/twilight/agent/gen/twilight/agent/machine/v1"
)

// AgentMachineCommandService accepts commands without claiming physical completion.
type AgentMachineCommandService interface {
	StartSession(context.Context, *machinev1.StartSessionRequest) (*commonv1.SessionReceipt, error)
	SubmitCommand(context.Context, *machinev1.SubmitCommandRequest) (*commonv1.CommandReceipt, error)
	CancelTurn(context.Context, *machinev1.CancelTurnRequest) (*commonv1.CommandReceipt, error)
	StopSession(context.Context, *machinev1.StopSessionRequest) (*commonv1.SessionReceipt, error)
	ResumeSession(context.Context, *machinev1.ResumeSessionRequest) (*commonv1.SessionReceipt, error)
	RespondApproval(context.Context, *machinev1.RespondApprovalRequest) (*commonv1.ApprovalReceipt, error)
	AskUser(context.Context, *machinev1.AskUserRequest) (*commonv1.WaitReceipt, error)
	AnswerWait(context.Context, *machinev1.AnswerWaitRequest) (*commonv1.WaitReceipt, error)
	RejectWait(context.Context, *machinev1.RejectWaitRequest) (*commonv1.WaitReceipt, error)
}

// AgentQueryService reads projected state by Session and event sequence.
type AgentQueryService interface {
	GetSession(context.Context, *machinev1.GetSessionRequest) (*machinev1.SessionView, error)
	GetCommandStatus(context.Context, *machinev1.GetCommandStatusRequest) (*machinev1.CommandView, error)
	GetEvents(context.Context, *machinev1.GetEventsRequest) (*machinev1.EventPage, error)
	GetWait(context.Context, *machinev1.GetWaitRequest) (*commonv1.WaitReceipt, error)
	ListPendingWaits(context.Context, *machinev1.ListPendingWaitsRequest) (*machinev1.WaitPage, error)
}

// SettlementStream receives notices that outcomes are readable.
type SettlementStream interface {
	Send(*effectv1.Settlement) error
}

// ProgressStream receives transient execution progress.
type ProgressStream interface {
	Send(*effectv1.ProgressFrame) error
}

// EffectExecutorService executes sealed assignments and exposes stable outcomes.
type EffectExecutorService interface {
	Validate(context.Context, *effectv1.ValidateRequest) (*effectv1.ValidateResponse, error)
	Dispatch(context.Context, *effectv1.DispatchRequest) (*effectv1.ExecutionView, error)
	Abort(context.Context, *effectv1.EffectRequest) (*effectv1.ExecutionView, error)
	Cancel(context.Context, *effectv1.EffectRequest) (*effectv1.ExecutionView, error)
	Attach(context.Context, *effectv1.EffectRequest) (*effectv1.ExecutionView, error)
	GetStatus(context.Context, *effectv1.EffectRequest) (*effectv1.ExecutionView, error)
	GetOutcome(context.Context, *effectv1.EffectRequest) (*effectv1.Outcome, error)
	Settlements(context.Context, *effectv1.SettlementsRequest, SettlementStream) error
	Progress(context.Context, *effectv1.ProgressRequest, ProgressStream) error
}
