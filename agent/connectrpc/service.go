package connectrpc

import (
	"context"
	"time"

	"github.com/felinics/twilight/agent/machine"
	"github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres"

	"github.com/felinics/twilight/agent/contracts"
	commonv1 "github.com/felinics/twilight/agent/gen/twilight/agent/common/v1"
	machinev1 "github.com/felinics/twilight/agent/gen/twilight/agent/machine/v1"
)

// Service exposes Command and Query APIs over the shared durable store.
type Service struct {
	store *postgres.Store
	waker machine.Waker
}

func NewService(store *postgres.Store, waker machine.Waker) *Service {
	return &Service{store: store, waker: waker}
}

func (s *Service) wake(ctx context.Context, sessionID string) error {
	if s.waker == nil {
		return nil
	}
	return s.waker.Wake(ctx, sessionID)
}

func (s *Service) StartSession(ctx context.Context, request *machinev1.StartSessionRequest) (*commonv1.SessionReceipt, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("request_id", request.RequestId); err != nil {
		return nil, asConnectError(err)
	}
	session, err := s.store.StartSession(ctx, request.SessionId, request.RequestId)
	if err != nil {
		return nil, asConnectError(err)
	}
	return sessionReceipt(session, request.RequestId), nil
}

func (s *Service) SubmitCommand(ctx context.Context, request *machinev1.SubmitCommandRequest) (*commonv1.CommandReceipt, error) {
	key, err := commandKeyFrom(request.SessionId, request.CommandId, request.TurnId, request.Generation)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("text", request.Text); err != nil {
		return nil, asConnectError(err)
	}
	command, err := s.store.SubmitCommand(ctx, store.SubmitCommandParams{Key: key, Text: request.Text})
	if err != nil {
		return nil, asConnectError(err)
	}
	return commandReceipt(command, ""), nil
}

func (s *Service) CancelTurn(ctx context.Context, request *machinev1.CancelTurnRequest) (*commonv1.CommandReceipt, error) {
	key, err := commandKeyFrom(request.SessionId, request.CommandId, request.TurnId, request.Generation)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("request_id", request.RequestId); err != nil {
		return nil, asConnectError(err)
	}
	command, err := s.store.CancelCommand(ctx, key)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := s.wake(ctx, key.SessionID); err != nil {
		return nil, asConnectError(err)
	}
	return commandReceipt(command, request.RequestId), nil
}

func (s *Service) StopSession(ctx context.Context, request *machinev1.StopSessionRequest) (*commonv1.SessionReceipt, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("request_id", request.RequestId); err != nil {
		return nil, asConnectError(err)
	}
	session, err := s.store.StopSession(ctx, request.SessionId, request.ExpectedGeneration, request.RequestId)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := s.wake(ctx, session.ID); err != nil {
		return nil, asConnectError(err)
	}
	return sessionReceipt(session, request.RequestId), nil
}

func (s *Service) ResumeSession(ctx context.Context, request *machinev1.ResumeSessionRequest) (*commonv1.SessionReceipt, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("request_id", request.RequestId); err != nil {
		return nil, asConnectError(err)
	}
	session, err := s.store.ResumeSession(ctx, request.SessionId, request.ExpectedGeneration, request.RequestId)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := s.wake(ctx, session.ID); err != nil {
		return nil, asConnectError(err)
	}
	return sessionReceipt(session, request.RequestId), nil
}

func (s *Service) RespondApproval(ctx context.Context, request *machinev1.RespondApprovalRequest) (*commonv1.ApprovalReceipt, error) {
	key, err := commandKeyFrom(request.SessionId, request.CommandId, request.TurnId, request.Generation)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("approval_id", request.ApprovalId); err != nil {
		return nil, asConnectError(err)
	}
	decision := store.ApprovalRejected
	if request.Decision == machinev1.ApprovalDecision_APPROVAL_DECISION_APPROVE {
		decision = store.ApprovalApproved
	} else if request.Decision != machinev1.ApprovalDecision_APPROVAL_DECISION_REJECT {
		return nil, asConnectError(contracts.ErrInvalidArgument)
	}
	approval, err := s.store.RespondApproval(ctx, key, request.ApprovalId, decision)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := s.wake(ctx, key.SessionID); err != nil {
		return nil, asConnectError(err)
	}
	return approvalReceipt(approval, key), nil
}

func (s *Service) AskUser(ctx context.Context, request *machinev1.AskUserRequest) (*commonv1.WaitReceipt, error) {
	key, err := commandKeyFrom(request.SessionId, request.CommandId, request.TurnId, request.Generation)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("wait_id", request.WaitId); err != nil {
		return nil, asConnectError(err)
	}
	if len(request.RequestPayload) == 0 {
		return nil, asConnectError(contracts.ErrInvalidArgument)
	}
	var expiresAt time.Time
	if request.ExpiresAtUnixMilli != 0 {
		expiresAt = time.UnixMilli(request.ExpiresAtUnixMilli)
	}
	wait, err := s.store.AskUser(ctx, key, request.WaitId, request.RequestPayload, expiresAt)
	if err != nil {
		return nil, asConnectError(err)
	}
	return waitReceipt(wait), nil
}

func (s *Service) AnswerWait(ctx context.Context, request *machinev1.AnswerWaitRequest) (*commonv1.WaitReceipt, error) {
	key, err := commandKeyFrom(request.SessionId, request.CommandId, request.TurnId, request.Generation)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("wait_id", request.WaitId); err != nil {
		return nil, asConnectError(err)
	}
	if len(request.ResponsePayload) == 0 {
		return nil, asConnectError(contracts.ErrInvalidArgument)
	}
	wait, err := s.store.AnswerWait(ctx, key, request.WaitId, request.ResponsePayload)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := s.wake(ctx, key.SessionID); err != nil {
		return nil, asConnectError(err)
	}
	return waitReceipt(wait), nil
}

func (s *Service) RejectWait(ctx context.Context, request *machinev1.RejectWaitRequest) (*commonv1.WaitReceipt, error) {
	key, err := commandKeyFrom(request.SessionId, request.CommandId, request.TurnId, request.Generation)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("wait_id", request.WaitId); err != nil {
		return nil, asConnectError(err)
	}
	wait, err := s.store.RejectWait(ctx, key, request.WaitId)
	if err != nil {
		return nil, asConnectError(err)
	}
	if err := s.wake(ctx, key.SessionID); err != nil {
		return nil, asConnectError(err)
	}
	return waitReceipt(wait), nil
}

func (s *Service) GetSession(ctx context.Context, request *machinev1.GetSessionRequest) (*machinev1.SessionView, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	session, err := s.store.GetSession(ctx, request.SessionId)
	if err != nil {
		return nil, asConnectError(err)
	}
	turns, err := s.store.ListActiveTurnIDs(ctx, request.SessionId)
	if err != nil {
		return nil, asConnectError(err)
	}
	return &machinev1.SessionView{SessionId: session.ID, Generation: session.Generation, Status: sessionStatus(session.Status), ActiveTurnIds: turns}, nil
}

func (s *Service) GetCommandStatus(ctx context.Context, request *machinev1.GetCommandStatusRequest) (*machinev1.CommandView, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("command_id", request.CommandId); err != nil {
		return nil, asConnectError(err)
	}
	command, err := s.store.GetCommand(ctx, request.SessionId, request.CommandId)
	if err != nil {
		return nil, asConnectError(err)
	}
	view := &machinev1.CommandView{Key: commandKey(command.Key), Status: commandStatus(command.Status), EffectOutcome: effectOutcome(command.EffectOutcome), ApprovalStatus: approvalStatus(command.ApprovalStatus), ApprovalId: command.ApprovalID}
	if command.EffectID != "" {
		view.Effect = effectKey(store.EffectKey{SessionID: command.Key.SessionID, TurnID: command.Key.TurnID, EffectID: command.EffectID, Generation: command.Key.Generation})
	}
	return view, nil
}

func (s *Service) GetEvents(ctx context.Context, request *machinev1.GetEventsRequest) (*machinev1.EventPage, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	limit := int(request.Limit)
	if limit == 0 {
		limit = 50
	}
	page, err := s.store.GetEvents(ctx, request.SessionId, request.AfterSequence, limit)
	if err != nil {
		return nil, asConnectError(err)
	}
	response := &machinev1.EventPage{NextSequence: page.NextSequence, HasMore: page.HasMore, SessionGeneration: page.SessionGeneration}
	for _, event := range page.Events {
		response.Events = append(response.Events, &machinev1.DomainEvent{
			EventId: event.ID, SessionId: event.SessionID, Sequence: event.Sequence, Generation: event.Generation,
			CommandId: event.CommandID, TurnId: event.TurnID, EffectId: event.EffectID, Type: eventType(event.Type),
			EffectOutcome: effectOutcome(event.EffectOutcome), ApprovalStatus: approvalStatus(event.Approval), ApprovalId: event.ApprovalID, Payload: event.Payload, OccurredAtUnixMilli: event.OccurredAt.UnixMilli(),
		})
	}
	return response, nil
}

func (s *Service) GetWait(ctx context.Context, request *machinev1.GetWaitRequest) (*commonv1.WaitReceipt, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	if err := requiredID("wait_id", request.WaitId); err != nil {
		return nil, asConnectError(err)
	}
	wait, err := s.store.GetWait(ctx, request.SessionId, request.WaitId)
	if err != nil {
		return nil, asConnectError(err)
	}
	return waitReceipt(wait), nil
}

func (s *Service) ListPendingWaits(ctx context.Context, request *machinev1.ListPendingWaitsRequest) (*machinev1.WaitPage, error) {
	if err := requiredID("session_id", request.SessionId); err != nil {
		return nil, asConnectError(err)
	}
	limit := int(request.Limit)
	if limit == 0 {
		limit = 50
	}
	if limit > 200 {
		return nil, asConnectError(contracts.ErrResourceExhausted)
	}
	waits, err := s.store.ListPendingWaits(ctx, limit+1)
	if err != nil {
		return nil, asConnectError(err)
	}
	response := &machinev1.WaitPage{}
	for _, wait := range waits {
		if wait.SessionID != request.SessionId {
			continue
		}
		if len(response.Waits) == limit {
			response.HasMore = true
			break
		}
		response.Waits = append(response.Waits, waitReceipt(wait))
	}
	return response, nil
}

func eventType(value string) machinev1.EventType {
	switch value {
	case "session_started":
		return machinev1.EventType_EVENT_TYPE_SESSION_STARTED
	case "session_stopped":
		return machinev1.EventType_EVENT_TYPE_SESSION_STOPPED
	case "session_resumed":
		return machinev1.EventType_EVENT_TYPE_SESSION_RESUMED
	case "command_accepted":
		return machinev1.EventType_EVENT_TYPE_COMMAND_ACCEPTED
	case "effect_accepted":
		return machinev1.EventType_EVENT_TYPE_EFFECT_ACCEPTED
	case "effect_settled":
		return machinev1.EventType_EVENT_TYPE_EFFECT_SETTLED
	case "approval_requested":
		return machinev1.EventType_EVENT_TYPE_APPROVAL_REQUESTED
	case "approval_resolved":
		return machinev1.EventType_EVENT_TYPE_APPROVAL_RESOLVED
	case "turn_completed":
		return machinev1.EventType_EVENT_TYPE_TURN_COMPLETED
	case "question_requested":
		return machinev1.EventType_EVENT_TYPE_QUESTION_REQUESTED
	case "question_resolved":
		return machinev1.EventType_EVENT_TYPE_QUESTION_RESOLVED
	case "question_expired":
		return machinev1.EventType_EVENT_TYPE_QUESTION_EXPIRED
	default:
		return machinev1.EventType_EVENT_TYPE_UNSPECIFIED
	}
}
