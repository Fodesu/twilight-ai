package contracts

import (
	"errors"

	"connectrpc.com/connect"
)

var (
	ErrInvalidArgument    = errors.New("contract: invalid argument")
	ErrNotFound           = errors.New("contract: not found")
	ErrConflict           = errors.New("contract: conflict")
	ErrStateConflict      = errors.New("contract: state conflict")
	ErrStaleGeneration    = errors.New("contract: stale generation")
	ErrSessionStopped     = errors.New("contract: session stopped")
	ErrApprovalClosed     = errors.New("contract: approval is no longer pending")
	ErrOutcomeNotReady    = errors.New("contract: outcome not ready")
	ErrOutcomeUnavailable = errors.New("contract: outcome unavailable")
	ErrDispatchRetryable  = errors.New("contract: dispatch retryable")
	ErrDispatchUnknown    = errors.New("contract: dispatch outcome unknown")
	ErrOwnershipLost      = errors.New("contract: ownership lost")
	ErrResourceExhausted  = errors.New("contract: resource exhausted")
	ErrUnimplemented      = errors.New("contract: unimplemented")
)

// ConnectCode maps contract failures to their public transport meaning.
func ConnectCode(err error) connect.Code {
	switch {
	case errors.Is(err, ErrInvalidArgument):
		return connect.CodeInvalidArgument
	case errors.Is(err, ErrNotFound):
		return connect.CodeNotFound
	case errors.Is(err, ErrConflict):
		return connect.CodeAlreadyExists
	case errors.Is(err, ErrStaleGeneration), errors.Is(err, ErrSessionStopped), errors.Is(err, ErrApprovalClosed), errors.Is(err, ErrOutcomeNotReady), errors.Is(err, ErrOutcomeUnavailable), errors.Is(err, ErrStateConflict):
		return connect.CodeFailedPrecondition
	case errors.Is(err, ErrDispatchRetryable):
		return connect.CodeUnavailable
	case errors.Is(err, ErrDispatchUnknown):
		return connect.CodeUnknown
	case errors.Is(err, ErrOwnershipLost):
		return connect.CodeAborted
	case errors.Is(err, ErrResourceExhausted):
		return connect.CodeResourceExhausted
	case errors.Is(err, ErrUnimplemented):
		return connect.CodeUnimplemented
	default:
		return connect.CodeInternal
	}
}
