package contracts

import (
	"errors"
	"fmt"
	"testing"

	"connectrpc.com/connect"
)

func TestConnectCode(t *testing.T) {
	cases := []struct {
		err  error
		want connect.Code
	}{
		{ErrInvalidArgument, connect.CodeInvalidArgument},
		{ErrNotFound, connect.CodeNotFound},
		{ErrConflict, connect.CodeAlreadyExists},
		{fmt.Errorf("wrapped: %w", ErrStaleGeneration), connect.CodeFailedPrecondition},
		{ErrSessionStopped, connect.CodeFailedPrecondition},
		{ErrApprovalClosed, connect.CodeFailedPrecondition},
		{ErrOutcomeNotReady, connect.CodeFailedPrecondition},
		{ErrOutcomeUnavailable, connect.CodeFailedPrecondition},
		{ErrDispatchRetryable, connect.CodeUnavailable},
		{ErrDispatchUnknown, connect.CodeUnknown},
		{ErrOwnershipLost, connect.CodeAborted},
		{ErrResourceExhausted, connect.CodeResourceExhausted},
		{ErrUnimplemented, connect.CodeUnimplemented},
		{errors.New("other"), connect.CodeInternal},
	}
	for _, tc := range cases {
		if got := ConnectCode(tc.err); got != tc.want {
			t.Errorf("ConnectCode(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
