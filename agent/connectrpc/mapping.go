package connectrpc

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/contracts"
	commonv1 "github.com/felinics/twilight/agent/gen/twilight/agent/common/v1"
	"github.com/felinics/twilight/agent/store"
)

func sessionReceipt(session store.Session, requestID string) *commonv1.SessionReceipt {
	return &commonv1.SessionReceipt{RequestId: requestID, SessionId: session.ID, Generation: session.Generation, Status: sessionStatus(session.Status)}
}

func commandReceipt(command store.Command, requestID string) *commonv1.CommandReceipt {
	return &commonv1.CommandReceipt{RequestId: requestID, Key: commandKey(command.Key), Status: commandStatus(command.Status)}
}

func approvalReceipt(approval store.Approval, key store.CommandKey) *commonv1.ApprovalReceipt {
	return &commonv1.ApprovalReceipt{ApprovalId: approval.ID, Key: commandKey(key), Status: approvalStatus(approval.Status)}
}

func waitReceipt(wait store.Wait) *commonv1.WaitReceipt {
	return &commonv1.WaitReceipt{
		WaitId: wait.ID, SessionId: wait.SessionID, TurnId: wait.TurnID, Generation: wait.Generation,
		Kind: waitKind(wait.Kind), Status: waitStatus(wait.Status), RequestPayload: wait.RequestPayload,
		ResponsePayload: wait.ResponsePayload, ExpiresAtUnixMilli: unixMilli(wait.ExpiresAt), ResolvedAtUnixMilli: unixMilli(wait.ResolvedAt),
	}
}

func commandKey(key store.CommandKey) *commonv1.CommandKey {
	return &commonv1.CommandKey{SessionId: key.SessionID, CommandId: key.CommandID, TurnId: key.TurnID, Generation: key.Generation}
}

func effectKey(key store.EffectKey) *commonv1.EffectKey {
	return &commonv1.EffectKey{SessionId: key.SessionID, TurnId: key.TurnID, EffectId: key.EffectID, Generation: key.Generation}
}

func sessionStatus(value store.SessionStatus) commonv1.SessionStatus {
	if value == store.SessionRunning {
		return commonv1.SessionStatus_SESSION_STATUS_RUNNING
	}
	return commonv1.SessionStatus_SESSION_STATUS_STOPPED
}

func commandStatus(value store.CommandStatus) commonv1.CommandStatus {
	switch value {
	case store.CommandAccepted:
		return commonv1.CommandStatus_COMMAND_STATUS_ACCEPTED
	case store.CommandActive:
		return commonv1.CommandStatus_COMMAND_STATUS_ACTIVE
	case store.CommandCancelling:
		return commonv1.CommandStatus_COMMAND_STATUS_CANCELLING
	case store.CommandSucceeded:
		return commonv1.CommandStatus_COMMAND_STATUS_SUCCEEDED
	case store.CommandFailed:
		return commonv1.CommandStatus_COMMAND_STATUS_FAILED
	case store.CommandCancelled:
		return commonv1.CommandStatus_COMMAND_STATUS_CANCELLED
	default:
		return commonv1.CommandStatus_COMMAND_STATUS_UNSPECIFIED
	}
}

func approvalStatus(value store.ApprovalStatus) commonv1.ApprovalStatus {
	switch value {
	case store.ApprovalPending:
		return commonv1.ApprovalStatus_APPROVAL_STATUS_PENDING
	case store.ApprovalApproved:
		return commonv1.ApprovalStatus_APPROVAL_STATUS_APPROVED
	case store.ApprovalRejected:
		return commonv1.ApprovalStatus_APPROVAL_STATUS_REJECTED
	case store.ApprovalWithdrawn:
		return commonv1.ApprovalStatus_APPROVAL_STATUS_WITHDRAWN
	case store.ApprovalAnswered:
		return commonv1.ApprovalStatus_APPROVAL_STATUS_ANSWERED
	case store.ApprovalExpired:
		return commonv1.ApprovalStatus_APPROVAL_STATUS_EXPIRED
	default:
		return commonv1.ApprovalStatus_APPROVAL_STATUS_UNSPECIFIED
	}
}

func effectOutcome(value store.EffectOutcome) commonv1.EffectOutcome {
	switch value {
	case store.OutcomeSucceeded:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_SUCCEEDED
	case store.OutcomeFailed:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_FAILED
	case store.OutcomeCancelled:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_CANCELLED
	case store.OutcomeUnknown:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_UNKNOWN
	case store.OutcomeAborted:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_ABORTED
	case store.OutcomeRejected:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_REJECTED
	case store.OutcomeAnswered:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_ANSWERED
	default:
		return commonv1.EffectOutcome_EFFECT_OUTCOME_UNSPECIFIED
	}
}

func waitKind(value store.WaitKind) commonv1.WaitKind {
	if value == store.WaitApproval {
		return commonv1.WaitKind_WAIT_KIND_APPROVAL
	}
	return commonv1.WaitKind_WAIT_KIND_QUESTION
}

func waitStatus(value store.WaitStatus) commonv1.WaitStatus {
	switch value {
	case store.WaitPending:
		return commonv1.WaitStatus_WAIT_STATUS_PENDING
	case store.WaitAnswered:
		return commonv1.WaitStatus_WAIT_STATUS_ANSWERED
	case store.WaitRejected:
		return commonv1.WaitStatus_WAIT_STATUS_REJECTED
	case store.WaitWithdrawn:
		return commonv1.WaitStatus_WAIT_STATUS_WITHDRAWN
	case store.WaitExpired:
		return commonv1.WaitStatus_WAIT_STATUS_EXPIRED
	default:
		return commonv1.WaitStatus_WAIT_STATUS_UNSPECIFIED
	}
}

func unixMilli(value time.Time) int64 {
	if value.IsZero() {
		return 0
	}
	return value.UnixMilli()
}

func requiredID(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%w: %s is required", contracts.ErrInvalidArgument, name)
	}
	return nil
}

func commandKeyFrom(sessionID, commandID, turnID string, generation uint64) (store.CommandKey, error) {
	key := store.CommandKey{SessionID: sessionID, CommandID: commandID, TurnID: turnID, Generation: generation}
	if err := contracts.ValidateCommandKey(&commonv1.CommandKey{SessionId: sessionID, CommandId: commandID, TurnId: turnID, Generation: generation}); err != nil {
		return store.CommandKey{}, err
	}
	return key, nil
}

func asConnectError(err error) error {
	if err == nil {
		return nil
	}
	var existing *connect.Error
	if errors.As(err, &existing) {
		return err
	}
	mapped := contracts.ErrConflict
	switch {
	case errors.Is(err, store.ErrNotFound):
		mapped = contracts.ErrNotFound
	case errors.Is(err, store.ErrStateConflict):
		mapped = contracts.ErrStateConflict
	case errors.Is(err, store.ErrStaleGeneration):
		mapped = contracts.ErrStaleGeneration
	case errors.Is(err, store.ErrSessionStopped):
		mapped = contracts.ErrSessionStopped
	case errors.Is(err, store.ErrOutcomeNotReady):
		mapped = contracts.ErrOutcomeNotReady
	case errors.Is(err, store.ErrOwnershipLost):
		mapped = contracts.ErrOwnershipLost
	case errors.Is(err, store.ErrResourceExhausted):
		mapped = contracts.ErrResourceExhausted
	case errors.Is(err, contracts.ErrInvalidArgument):
		mapped = contracts.ErrInvalidArgument
	}
	return connect.NewError(contracts.ConnectCode(mapped), err)
}
