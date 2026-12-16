package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres/gen"
)

func (s *Store) DispatchEffect(ctx context.Context, assignment store.Assignment) (result store.Execution, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		response := assignment.Response
		if response == "" {
			response = store.DirectExecution
		}
		placement := assignment.Placement
		if placement == "" {
			placement = store.PlacementProcess
		}
		affected, err := q.InsertEffect(ctx, gen.InsertEffectParams{
			SessionID: assignment.Key.SessionID, EffectID: assignment.Key.EffectID, TurnID: assignment.Key.TurnID,
			Generation: int64(assignment.Key.Generation), Kind: string(assignment.Kind),
			ModelRef: pgText(assignment.ModelRef), ToolRef: pgText(assignment.ToolRef),
			CanonicalPayload: assignment.CanonicalPayload, PayloadDigest: assignment.PayloadDigest, ReplayPolicy: string(assignment.Replay),
			ResponsePolicy: string(response), Placement: string(placement),
		})
		if err != nil {
			return err
		}
		if affected == 0 {
			digest, err := q.GetEffectDigest(ctx, gen.GetEffectDigestParams{SessionID: assignment.Key.SessionID, EffectID: assignment.Key.EffectID})
			if err != nil {
				return translateError(err)
			}
			if digest != assignment.PayloadDigest {
				return store.ErrConflict
			}
			result, err = getEffect(ctx, tx, assignment.Key)
			return err
		}
		command, err := q.GetCommandByTurnForUpdate(ctx, gen.GetCommandByTurnForUpdateParams{SessionID: assignment.Key.SessionID, TurnID: assignment.Key.TurnID})
		if err != nil {
			return translateError(err)
		}
		if uint64(command.Generation) != assignment.Key.Generation {
			return store.ErrStaleGeneration
		}
		if command.Status != string(store.CommandAccepted) && command.Status != string(store.CommandActive) {
			return store.ErrStateConflict
		}
		if assignment.Response == store.UserInputRequired {
			return store.ErrStateConflict
		}
		if assignment.Response == store.ApprovalRequired {
			approval, err := q.GetCommandForUpdate(ctx, gen.GetCommandForUpdateParams{SessionID: assignment.Key.SessionID, CommandID: command.CommandID})
			if err != nil {
				return translateError(err)
			}
			if approval.ApprovalStatus.String != string(store.ApprovalApproved) {
				return store.ErrStateConflict
			}
		}
		if err := q.UpdateCommandEffectAccepted(ctx, gen.UpdateCommandEffectAcceptedParams{SessionID: assignment.Key.SessionID, CommandID: command.CommandID, EffectID: pgText(assignment.Key.EffectID)}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: assignment.Key.SessionID, Generation: assignment.Key.Generation, CommandID: command.CommandID, TurnID: assignment.Key.TurnID, EffectID: assignment.Key.EffectID, Type: "effect_accepted"}); err != nil {
			return err
		}
		result, err = getEffect(ctx, tx, assignment.Key)
		return err
	})
	return result, err
}

func (s *Store) AbortEffect(ctx context.Context, key store.EffectKey) (result store.Execution, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		if err := gen.New(tx).InsertAbortedEffect(ctx, gen.InsertAbortedEffectParams{SessionID: key.SessionID, EffectID: key.EffectID, TurnID: key.TurnID, Generation: int64(key.Generation)}); err != nil {
			return err
		}
		result, err = getEffect(ctx, tx, key)
		return err
	})
	return result, err
}

func (s *Store) CancelEffect(ctx context.Context, key store.EffectKey) (result store.Execution, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		affected, err := q.CancelAcceptedEffect(ctx, gen.CancelAcceptedEffectParams{SessionID: key.SessionID, EffectID: key.EffectID})
		if err != nil {
			return err
		}
		if affected == 0 {
			return store.ErrStateConflict
		}
		result, err = getEffect(ctx, tx, key)
		return err
	})
	return result, err
}

func (s *Store) ClaimEffect(ctx context.Context, key store.EffectKey, owner string, leaseSeconds int) (result store.Execution, err error) {
	if leaseSeconds <= 0 {
		return result, store.ErrResourceExhausted
	}
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		affected, err := q.ClaimEffect(ctx, gen.ClaimEffectParams{SessionID: key.SessionID, EffectID: key.EffectID, Owner: owner, Column4: int32(leaseSeconds)})
		if err != nil {
			return err
		}
		if affected == 0 {
			return store.ErrOwnershipLost
		}
		result, err = getEffect(ctx, tx, key)
		return err
	})
	return result, err
}

func (s *Store) RenewEffectLease(ctx context.Context, key store.EffectKey, owner string, token uint64, leaseSeconds int) error {
	if leaseSeconds <= 0 {
		return store.ErrResourceExhausted
	}
	affected, err := s.queries.RenewEffectLease(ctx, gen.RenewEffectLeaseParams{SessionID: key.SessionID, EffectID: key.EffectID, Owner: owner, Column4: int32(leaseSeconds), LeaseToken: int64(token)})
	if err != nil {
		return err
	}
	if affected == 0 {
		return store.ErrOwnershipLost
	}
	return nil
}

func (s *Store) ReleaseEffectOwner(ctx context.Context, key store.EffectKey, owner string) error {
	return s.queries.ReleaseEffectOwner(ctx, gen.ReleaseEffectOwnerParams{SessionID: key.SessionID, EffectID: key.EffectID, Owner: owner})
}

func (s *Store) StartEffect(ctx context.Context, key store.EffectKey, owner string, token uint64, maxAttempts int) (result store.Execution, err error) {
	if maxAttempts <= 0 {
		return result, store.ErrResourceExhausted
	}
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		current, err := getEffectForUpdate(ctx, tx, key)
		if err != nil {
			return err
		}
		if current.Owner != owner || current.LeaseToken != token {
			return store.ErrOwnershipLost
		}
		if current.State != store.ExecutionAccepted || current.Backend != store.BackendMissing || current.CancelRequested {
			return store.ErrStateConflict
		}
		if int(current.Attempts) >= maxAttempts || (current.Attempts > 0 && current.Assignment.Replay != store.ReplayAllowed) {
			return store.ErrStateConflict
		}
		affected, err := q.StartEffect(ctx, gen.StartEffectParams{SessionID: key.SessionID, EffectID: key.EffectID})
		if err != nil {
			return err
		}
		if affected == 0 {
			return store.ErrOwnershipLost
		}
		result, err = getEffect(ctx, tx, key)
		return err
	})
	return result, err
}

func (s *Store) CompleteBackend(ctx context.Context, key store.EffectKey, outcome store.EffectOutcome) error {
	if outcome != store.OutcomeSucceeded && outcome != store.OutcomeFailed {
		return store.ErrStateConflict
	}
	return s.queries.CompleteBackend(ctx, gen.CompleteBackendParams{SessionID: key.SessionID, EffectID: key.EffectID, Backend: string(outcome)})
}

func (s *Store) CancelBackend(ctx context.Context, key store.EffectKey) error {
	return s.queries.CancelBackend(ctx, gen.CancelBackendParams{SessionID: key.SessionID, EffectID: key.EffectID})
}

func (s *Store) LoseBackend(ctx context.Context, key store.EffectKey) error {
	return s.queries.LoseBackend(ctx, gen.LoseBackendParams{SessionID: key.SessionID, EffectID: key.EffectID})
}

func (s *Store) SettleEffect(ctx context.Context, key store.EffectKey, owner string, token uint64) (store.Execution, error) {
	return s.settleEffect(ctx, key, owner, token, "", 0)
}

func (s *Store) SettleCancelledBeforeStart(ctx context.Context, key store.EffectKey, owner string, token uint64) (store.Execution, error) {
	return s.settleEffect(ctx, key, owner, token, store.OutcomeCancelled, 0)
}

func (s *Store) SettleUnknown(ctx context.Context, key store.EffectKey, owner string, token uint64, maxAttempts int) (store.Execution, error) {
	if maxAttempts <= 0 {
		return store.Execution{}, store.ErrResourceExhausted
	}
	return s.settleEffect(ctx, key, owner, token, store.OutcomeUnknown, maxAttempts)
}

func (s *Store) settleEffect(ctx context.Context, key store.EffectKey, owner string, token uint64, forced store.EffectOutcome, maxAttempts int) (result store.Execution, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		current, err := getEffectForUpdate(ctx, tx, key)
		if err != nil {
			return err
		}
		if current.Owner != owner || current.LeaseToken != token {
			return store.ErrOwnershipLost
		}
		if current.State != store.ExecutionAccepted {
			return store.ErrStateConflict
		}
		outcome := forced
		if outcome == "" {
			switch current.Backend {
			case store.BackendSucceeded, store.BackendFailed, store.BackendCancelled:
				outcome = store.EffectOutcome(current.Backend)
			default:
				return store.ErrOutcomeNotReady
			}
		} else if outcome == store.OutcomeCancelled {
			if current.Backend != store.BackendMissing || current.Attempts != 0 || !current.CancelRequested {
				return store.ErrStateConflict
			}
		} else if outcome == store.OutcomeUnknown {
			if current.Backend != store.BackendMissing || current.Attempts == 0 || (!current.CancelRequested && current.Assignment.Replay == store.ReplayAllowed && int(current.Attempts) < maxAttempts) {
				return store.ErrStateConflict
			}
		}
		affected, err := q.SettleEffect(ctx, gen.SettleEffectParams{SessionID: key.SessionID, EffectID: key.EffectID, Outcome: pgText(string(outcome))})
		if err != nil {
			return err
		}
		if affected == 0 {
			return store.ErrOwnershipLost
		}
		commandID, err := q.GetCommandIDByTurn(ctx, gen.GetCommandIDByTurnParams{SessionID: key.SessionID, TurnID: key.TurnID})
		if err != nil {
			return translateError(err)
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: commandID, TurnID: key.TurnID, EffectID: key.EffectID, Type: "effect_settled", EffectOutcome: outcome}); err != nil {
			return err
		}
		result, err = getEffect(ctx, tx, key)
		return err
	})
	return result, err
}

func (s *Store) GetEffect(ctx context.Context, key store.EffectKey) (store.Execution, error) {
	return getEffect(ctx, s.pool, key)
}

func getEffectForUpdate(ctx context.Context, tx pgx.Tx, key store.EffectKey) (store.Execution, error) {
	return getEffectQuery(ctx, tx, key, true)
}

func getEffect(ctx context.Context, tx dbtx, key store.EffectKey) (store.Execution, error) {
	return getEffectQuery(ctx, tx, key, false)
}

func getEffectQuery(ctx context.Context, tx dbtx, key store.EffectKey, forUpdate bool) (result store.Execution, err error) {
	result.Key = key
	result.Assignment.Key = key
	if forUpdate {
		row, err := gen.New(tx).GetEffectForUpdate(ctx, gen.GetEffectForUpdateParams{SessionID: key.SessionID, EffectID: key.EffectID})
		if err != nil {
			return result, translateError(err)
		}
		result = executionFromUpdateRow(row, key)
		return result, nil
	}
	row, err := gen.New(tx).GetEffect(ctx, gen.GetEffectParams{SessionID: key.SessionID, EffectID: key.EffectID})
	if err != nil {
		return result, translateError(err)
	}
	result = executionFromRow(row, key)
	return result, nil
}

func executionFromRow(row gen.GetEffectRow, key store.EffectKey) store.Execution {
	result := store.Execution{Key: key, State: store.ExecutionState(row.State), Owner: row.Owner, LeaseToken: uint64(row.LeaseToken),
		Attempts: uint32(row.Attempts), CancelRequested: row.CancelRequested, CancelAttempt: uint32(row.CancelAttempt), Backend: store.BackendState(row.Backend)}
	result.Assignment = store.Assignment{Key: key, Kind: store.AssignmentKind(row.Kind), ModelRef: row.ModelRef.String, ToolRef: row.ToolRef.String,
		CanonicalPayload: row.CanonicalPayload, PayloadDigest: row.PayloadDigest, Replay: store.ReplayPolicy(row.ReplayPolicy),
		Response: store.ResponsePolicy(row.ResponsePolicy), Placement: store.ToolPlacement(row.Placement)}
	if row.Outcome.Valid {
		result.Outcome = &store.Outcome{Result: store.EffectOutcome(row.Outcome.String), Payload: row.OutcomePayload, FailureCode: row.FailureCode.String, FailureMessage: row.FailureMessage.String, Retryable: row.Retryable}
	}
	result.Attachment = attachmentFor(result)
	return result
}

func executionFromUpdateRow(row gen.GetEffectForUpdateRow, key store.EffectKey) store.Execution {
	result := store.Execution{Key: key, State: store.ExecutionState(row.State), Owner: row.Owner, LeaseToken: uint64(row.LeaseToken),
		Attempts: uint32(row.Attempts), CancelRequested: row.CancelRequested, CancelAttempt: uint32(row.CancelAttempt), Backend: store.BackendState(row.Backend)}
	result.Assignment = store.Assignment{Key: key, Kind: store.AssignmentKind(row.Kind), ModelRef: row.ModelRef.String, ToolRef: row.ToolRef.String,
		CanonicalPayload: row.CanonicalPayload, PayloadDigest: row.PayloadDigest, Replay: store.ReplayPolicy(row.ReplayPolicy),
		Response: store.ResponsePolicy(row.ResponsePolicy), Placement: store.ToolPlacement(row.Placement)}
	if row.Outcome.Valid {
		result.Outcome = &store.Outcome{Result: store.EffectOutcome(row.Outcome.String), Payload: row.OutcomePayload, FailureCode: row.FailureCode.String, FailureMessage: row.FailureMessage.String, Retryable: row.Retryable}
	}
	result.Attachment = attachmentFor(result)
	return result
}

func attachmentFor(execution store.Execution) store.AttachmentState {
	if execution.State == store.ExecutionAborted {
		return store.AttachmentAborted
	}
	switch execution.Backend {
	case store.BackendRunning:
		return store.AttachmentActive
	case store.BackendSucceeded, store.BackendFailed, store.BackendCancelled:
		return store.AttachmentTerminal
	case store.BackendMissing:
		if execution.Attempts > 0 {
			return store.AttachmentMissing
		}
	}
	if execution.Owner == "" && execution.State == store.ExecutionAccepted {
		return store.AttachmentOrphaned
	}
	return store.AttachmentMissing
}
