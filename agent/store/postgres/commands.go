package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres/gen"
)

func (s *Store) StartSession(ctx context.Context, sessionID, requestID string) (result store.Session, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		existing, err := sessionReceipt(ctx, tx, sessionID, requestID, "start")
		if err == nil {
			result = existing
			return nil
		}
		if err != store.ErrNotFound {
			return err
		}
		if err := q.InsertSession(ctx, sessionID); err != nil {
			return store.ErrConflict
		}
		if err := q.InsertProjectionCursor(ctx, sessionID); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: sessionID, Generation: 1, Type: "session_started"}); err != nil {
			return err
		}
		if err := q.InsertSessionReceipt(ctx, gen.InsertSessionReceiptParams{SessionID: sessionID, RequestID: requestID, Kind: "start", Generation: 1, Status: string(store.SessionRunning)}); err != nil {
			return err
		}
		result = store.Session{ID: sessionID, Generation: 1, Status: store.SessionRunning}
		return nil
	})
	return result, err
}

func (s *Store) StopSession(ctx context.Context, sessionID string, expectedGeneration uint64, requestID string) (store.Session, error) {
	return s.changeSession(ctx, sessionID, expectedGeneration, requestID, store.SessionStopped)
}

func (s *Store) ResumeSession(ctx context.Context, sessionID string, expectedGeneration uint64, requestID string) (store.Session, error) {
	return s.changeSession(ctx, sessionID, expectedGeneration, requestID, store.SessionRunning)
}

func (s *Store) changeSession(ctx context.Context, sessionID string, expected uint64, requestID string, target store.SessionStatus) (result store.Session, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		kind := "stop"
		if target == store.SessionRunning {
			kind = "resume"
		}
		existing, err := sessionReceipt(ctx, tx, sessionID, requestID, kind)
		if err == nil {
			result = existing
			return nil
		}
		if err != store.ErrNotFound {
			return err
		}
		current, err := q.GetSessionForUpdate(ctx, sessionID)
		if err != nil {
			return translateError(err)
		}
		if uint64(current.Generation) != expected {
			return store.ErrStaleGeneration
		}
		if store.SessionStatus(current.Status) == target {
			result = store.Session{ID: sessionID, Generation: uint64(current.Generation), Status: target}
			return nil
		}
		next := current.Generation + 1
		if err := q.UpdateSessionStatus(ctx, gen.UpdateSessionStatusParams{SessionID: sessionID, Generation: next, Status: string(target)}); err != nil {
			return err
		}
		if target == store.SessionStopped {
			if err := q.UpdateCommandsCancelling(ctx, sessionID); err != nil {
				return err
			}
			if err := q.AbortUnstartedSessionEffects(ctx, sessionID); err != nil {
				return err
			}
			if err := q.CancelAcceptedSessionEffects(ctx, sessionID); err != nil {
				return err
			}
			withdrawn, err := q.WithdrawSessionApprovals(ctx, sessionID)
			if err != nil {
				return err
			}
			for _, approval := range withdrawn {
				commandID, err := q.GetCommandIDByTurn(ctx, gen.GetCommandIDByTurnParams{SessionID: sessionID, TurnID: approval.TurnID})
				if err != nil {
					return translateError(err)
				}
				if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: sessionID, Generation: uint64(next), CommandID: commandID, TurnID: approval.TurnID, Type: "approval_resolved", ApprovalID: approval.ApprovalID, Approval: store.ApprovalWithdrawn}); err != nil {
					return err
				}
			}
			pendingWaits, err := q.WithdrawSessionWaits(ctx, sessionID)
			if err != nil {
				return err
			}
			for _, wait := range pendingWaits {
				commandID, err := q.GetCommandIDByTurn(ctx, gen.GetCommandIDByTurnParams{SessionID: sessionID, TurnID: wait.TurnID})
				if err != nil {
					return translateError(err)
				}
				if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: sessionID, Generation: uint64(next), CommandID: commandID, TurnID: wait.TurnID, Type: "question_resolved", ApprovalID: wait.WaitID, Approval: store.ApprovalWithdrawn}); err != nil {
					return err
				}
			}
		}
		eventType := "session_stopped"
		if target == store.SessionRunning {
			eventType, kind = "session_resumed", "resume"
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: sessionID, Generation: uint64(next), Type: eventType}); err != nil {
			return err
		}
		if err := q.InsertSessionReceipt(ctx, gen.InsertSessionReceiptParams{SessionID: sessionID, RequestID: requestID, Kind: kind, Generation: next, Status: string(target)}); err != nil {
			return err
		}
		result = store.Session{ID: sessionID, Generation: uint64(next), Status: target}
		return nil
	})
	return result, err
}

func sessionReceipt(ctx context.Context, tx pgx.Tx, sessionID, requestID, kind string) (store.Session, error) {
	row, err := gen.New(tx).GetSessionReceipt(ctx, gen.GetSessionReceiptParams{SessionID: sessionID, RequestID: requestID})
	if err != nil {
		return store.Session{}, translateError(err)
	}
	if row.Kind != kind {
		return store.Session{}, store.ErrConflict
	}
	return store.Session{ID: sessionID, Generation: uint64(row.Generation), Status: store.SessionStatus(row.Status)}, nil
}

func (s *Store) SubmitCommand(ctx context.Context, params store.SubmitCommandParams) (result store.Command, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		session, err := q.GetSessionForUpdate(ctx, params.Key.SessionID)
		if err != nil {
			return translateError(err)
		}
		if session.Status != string(store.SessionRunning) {
			return store.ErrSessionStopped
		}
		if uint64(session.Generation) != params.Key.Generation {
			return store.ErrStaleGeneration
		}
		affected, err := q.InsertCommand(ctx, gen.InsertCommandParams{SessionID: params.Key.SessionID, CommandID: params.Key.CommandID, TurnID: params.Key.TurnID, Generation: int64(params.Key.Generation), Body: params.Text})
		if err != nil {
			return err
		}
		if affected == 0 {
			identity, err := q.GetCommandIdentity(ctx, gen.GetCommandIdentityParams{SessionID: params.Key.SessionID, CommandID: params.Key.CommandID})
			if err != nil {
				return translateError(err)
			}
			if identity.TurnID != params.Key.TurnID || identity.Body != params.Text {
				return store.ErrConflict
			}
			result, err = getCommand(ctx, tx, params.Key.SessionID, params.Key.CommandID, false)
			return err
		}
		if err := q.InsertOutbox(ctx, gen.InsertOutboxParams{SessionID: params.Key.SessionID, CommandID: params.Key.CommandID, Payload: []byte(params.Text)}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: params.Key.SessionID, Generation: params.Key.Generation, CommandID: params.Key.CommandID, TurnID: params.Key.TurnID, Type: "command_accepted"}); err != nil {
			return err
		}
		result = store.Command{Key: params.Key, Status: store.CommandAccepted, Text: params.Text}
		return nil
	})
	return result, err
}

func (s *Store) GetSession(ctx context.Context, sessionID string) (store.Session, error) {
	row, err := s.queries.GetSession(ctx, sessionID)
	if err != nil {
		return store.Session{}, translateError(err)
	}
	return store.Session{ID: sessionID, Generation: uint64(row.Generation), Status: store.SessionStatus(row.Status)}, nil
}

func (s *Store) ListActiveTurnIDs(ctx context.Context, sessionID string) ([]string, error) {
	return s.queries.ListActiveTurnIDs(ctx, sessionID)
}

func getCommand(ctx context.Context, tx dbtx, sessionID, commandID string, projected bool) (result store.Command, err error) {
	result.Key.SessionID, result.Key.CommandID = sessionID, commandID
	if projected {
		row, err := gen.New(tx).GetProjectedCommand(ctx, gen.GetProjectedCommandParams{SessionID: sessionID, CommandID: commandID})
		if err != nil {
			return result, translateError(err)
		}
		result.Key.TurnID, result.Key.Generation, result.Status, result.Text = row.TurnID, uint64(row.Generation), store.CommandStatus(row.Status), row.Body
		result.EffectID, result.EffectOutcome, result.ApprovalID, result.ApprovalStatus = row.EffectID.String, store.EffectOutcome(row.EffectOutcome.String), row.ApprovalID.String, store.ApprovalStatus(row.ApprovalStatus.String)
		return result, nil
	}
	row, err := gen.New(tx).GetCommandForUpdate(ctx, gen.GetCommandForUpdateParams{SessionID: sessionID, CommandID: commandID})
	if err != nil {
		return result, translateError(err)
	}
	result.Key.TurnID, result.Key.Generation, result.Status, result.Text = row.TurnID, uint64(row.Generation), store.CommandStatus(row.Status), row.Body
	result.EffectID, result.EffectOutcome, result.ApprovalID, result.ApprovalStatus = row.EffectID.String, store.EffectOutcome(row.EffectOutcome.String), row.ApprovalID.String, store.ApprovalStatus(row.ApprovalStatus.String)
	return result, nil
}

func (s *Store) GetCommand(ctx context.Context, sessionID, commandID string) (store.Command, error) {
	return getCommand(ctx, s.pool, sessionID, commandID, true)
}

func (s *Store) PendingOutbox(ctx context.Context, limit int) ([]store.OutboxMessage, error) {
	if limit <= 0 || limit > 1000 {
		return nil, store.ErrResourceExhausted
	}
	rows, err := s.queries.PendingOutbox(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	result := make([]store.OutboxMessage, 0, len(rows))
	for _, row := range rows {
		result = append(result, store.OutboxMessage{SessionID: row.SessionID, CommandID: row.CommandID, State: row.State, Payload: row.Payload})
	}
	return result, nil
}

func (s *Store) MarkOutboxSent(ctx context.Context, sessionID, commandID string) error {
	return s.queries.MarkOutboxSent(ctx, gen.MarkOutboxSentParams{SessionID: sessionID, CommandID: commandID})
}

func (s *Store) MarkPublished(ctx context.Context, sessionID, commandID string) error {
	affected, err := s.queries.MarkOutboxPublished(ctx, gen.MarkOutboxPublishedParams{SessionID: sessionID, CommandID: commandID})
	if err != nil {
		return err
	}
	if affected == 0 {
		state, err := s.queries.GetOutboxState(ctx, gen.GetOutboxStateParams{SessionID: sessionID, CommandID: commandID})
		if err != nil {
			return translateError(err)
		}
		if state != "marked" {
			return store.ErrStateConflict
		}
	}
	return nil
}

func (s *Store) CancelCommand(ctx context.Context, key store.CommandKey) (result store.Command, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		command, err := getCommand(ctx, tx, key.SessionID, key.CommandID, false)
		if err != nil {
			return err
		}
		if command.Status == store.CommandSucceeded || command.Status == store.CommandFailed || command.Status == store.CommandCancelled {
			result = command
			return nil
		}
		if err := q.CancelCommand(ctx, gen.CancelCommandParams{SessionID: key.SessionID, CommandID: key.CommandID}); err != nil {
			return err
		}
		if command.EffectID != "" {
			if _, err := q.CancelAcceptedEffect(ctx, gen.CancelAcceptedEffectParams{SessionID: key.SessionID, EffectID: command.EffectID}); err != nil {
				return err
			}
		}
		withdrawn, err := q.WithdrawTurnApprovals(ctx, gen.WithdrawTurnApprovalsParams{SessionID: key.SessionID, TurnID: key.TurnID})
		if err != nil {
			return err
		}
		for _, approval := range withdrawn {
			if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: key.CommandID, TurnID: key.TurnID, Type: "approval_resolved", ApprovalID: approval.ApprovalID, Approval: store.ApprovalWithdrawn}); err != nil {
				return err
			}
		}
		pendingWaits, err := q.WithdrawTurnWaits(ctx, gen.WithdrawTurnWaitsParams{SessionID: key.SessionID, TurnID: key.TurnID})
		if err != nil {
			return err
		}
		for _, wait := range pendingWaits {
			if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: key.CommandID, TurnID: key.TurnID, Type: "question_resolved", ApprovalID: wait.WaitID, Approval: store.ApprovalWithdrawn}); err != nil {
				return err
			}
		}
		result = command
		result.Status = store.CommandCancelling
		return nil
	})
	return result, err
}

func (s *Store) CompleteCommand(ctx context.Context, params store.CompleteCommandParams) (result store.Command, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		command, err := getCommand(ctx, tx, params.Key.SessionID, params.Key.CommandID, false)
		if err != nil {
			return err
		}
		if command.Status == store.CommandSucceeded || command.Status == store.CommandFailed || command.Status == store.CommandCancelled {
			result = command
			return nil
		}
		outcome := ""
		if command.EffectID == "" {
			if command.ApprovalStatus == store.ApprovalAnswered {
				outcome = string(store.OutcomeAnswered)
			} else if command.ApprovalStatus == store.ApprovalRejected {
				outcome = string(store.OutcomeRejected)
			} else if command.ApprovalStatus == store.ApprovalExpired {
				outcome = string(store.OutcomeUnknown)
			} else if command.ApprovalStatus == store.ApprovalWithdrawn {
				outcome = string(store.OutcomeAborted)
			} else if command.Status == store.CommandCancelling {
				outcome = string(store.OutcomeAborted)
			} else {
				return store.ErrOutcomeNotReady
			}
		} else {
			effect, err := q.GetEffectForUpdate(ctx, gen.GetEffectForUpdateParams{SessionID: params.Key.SessionID, EffectID: command.EffectID})
			if err != nil {
				return translateError(err)
			}
			if effect.State != string(store.ExecutionSettled) && effect.State != string(store.ExecutionAborted) {
				return store.ErrOutcomeNotReady
			}
			outcome = effect.Outcome.String
		}
		status := store.CommandFailed
		if command.Status == store.CommandCancelling {
			status = store.CommandCancelled
		} else if outcome == string(store.OutcomeSucceeded) || outcome == string(store.OutcomeAnswered) {
			status = store.CommandSucceeded
		}
		if err := q.CompleteCommand(ctx, gen.CompleteCommandParams{SessionID: params.Key.SessionID, CommandID: params.Key.CommandID, Status: string(status), EffectOutcome: pgText(outcome)}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: params.Key.SessionID, Generation: command.Key.Generation, CommandID: params.Key.CommandID, TurnID: command.Key.TurnID, EffectID: command.EffectID, Type: "turn_completed", EffectOutcome: store.EffectOutcome(outcome)}); err != nil {
			return err
		}
		result = command
		result.Status, result.EffectOutcome = status, store.EffectOutcome(outcome)
		return nil
	})
	return result, err
}

func (s *Store) GetEvents(ctx context.Context, sessionID string, after uint64, limit int) (store.EventPage, error) {
	if limit <= 0 || limit > 1000 {
		return store.EventPage{}, store.ErrResourceExhausted
	}
	session, err := s.GetSession(ctx, sessionID)
	if err != nil {
		return store.EventPage{}, err
	}
	rows, err := s.queries.GetEventsAfter(ctx, gen.GetEventsAfterParams{SessionID: sessionID, Sequence: int64(after), Limit: int32(limit + 1)})
	if err != nil {
		return store.EventPage{}, err
	}
	result := store.EventPage{NextSequence: after, SessionGeneration: session.Generation}
	for _, row := range rows {
		result.Events = append(result.Events, store.DomainEvent{
			ID: row.EventID, SessionID: row.SessionID, Sequence: uint64(row.Sequence), Generation: uint64(row.Generation),
			CommandID: row.CommandID.String, TurnID: row.TurnID.String, EffectID: row.EffectID.String,
			Type: row.Type, EffectOutcome: store.EffectOutcome(row.EffectOutcome.String), ApprovalID: row.ApprovalID.String, Approval: store.ApprovalStatus(row.ApprovalStatus.String), Payload: row.Payload, OccurredAt: row.OccurredAt.Time,
		})
		result.NextSequence = uint64(row.Sequence)
		if len(result.Events) == limit {
			break
		}
	}
	if len(result.Events) == limit {
		_, err := s.queries.GetNextEventSequence(ctx, gen.GetNextEventSequenceParams{SessionID: sessionID, Sequence: int64(result.NextSequence)})
		if err == nil {
			result.HasMore = true
		} else if !errors.Is(err, pgx.ErrNoRows) {
			return store.EventPage{}, translateError(err)
		}
	}
	return result, nil
}

func (s *Store) ProjectNext(ctx context.Context, sessionID string) (bool, error) {
	applied := false
	err := s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		cursor, err := q.GetProjectionCursorForUpdate(ctx, sessionID)
		if err != nil {
			return translateError(err)
		}
		event, err := q.GetNextProjectionEvent(ctx, gen.GetNextProjectionEventParams{SessionID: sessionID, Sequence: cursor})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return translateError(err)
		}
		switch event.Type {
		case "command_accepted":
			command, err := getCommand(ctx, tx, sessionID, event.CommandID.String, false)
			if err != nil {
				return err
			}
			if err := q.InsertCommandProjection(ctx, gen.InsertCommandProjectionParams{SessionID: sessionID, CommandID: event.CommandID.String, TurnID: command.Key.TurnID, Generation: int64(command.Key.Generation), Body: command.Text}); err != nil {
				return err
			}
		case "effect_accepted":
			if err := q.UpdateProjectionEffectAccepted(ctx, gen.UpdateProjectionEffectAcceptedParams{SessionID: sessionID, CommandID: event.CommandID.String, EffectID: event.EffectID}); err != nil {
				return err
			}
		case "effect_settled":
			if err := q.UpdateProjectionEffectOutcome(ctx, gen.UpdateProjectionEffectOutcomeParams{SessionID: sessionID, CommandID: event.CommandID.String, EffectOutcome: event.EffectOutcome}); err != nil {
				return err
			}
		case "approval_requested", "approval_resolved", "question_requested", "question_resolved", "question_expired":
			if err := q.UpdateProjectionApproval(ctx, gen.UpdateProjectionApprovalParams{SessionID: sessionID, CommandID: event.CommandID.String, ApprovalID: event.ApprovalID, ApprovalStatus: event.ApprovalStatus}); err != nil {
				return err
			}
			if event.EffectOutcome.Valid {
				if err := q.UpdateProjectionEffectOutcome(ctx, gen.UpdateProjectionEffectOutcomeParams{SessionID: sessionID, CommandID: event.CommandID.String, EffectOutcome: event.EffectOutcome}); err != nil {
					return err
				}
			}
		case "turn_completed":
			command, err := getCommand(ctx, tx, sessionID, event.CommandID.String, false)
			if err != nil {
				return err
			}
			if err := q.UpdateProjectionTurnCompleted(ctx, gen.UpdateProjectionTurnCompletedParams{SessionID: sessionID, CommandID: event.CommandID.String, Status: string(command.Status), EffectOutcome: event.EffectOutcome}); err != nil {
				return err
			}
		}
		if err := q.AdvanceProjectionCursor(ctx, gen.AdvanceProjectionCursorParams{SessionID: sessionID, Cursor: event.Sequence}); err != nil {
			return err
		}
		applied = true
		return nil
	})
	return applied, err
}

func (s *Store) ResetProjection(ctx context.Context, sessionID string) error {
	return s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		if err := q.DeleteCommandProjection(ctx, sessionID); err != nil {
			return err
		}
		return q.ResetProjectionCursor(ctx, sessionID)
	})
}
