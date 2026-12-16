package postgres

import (
	"bytes"
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres/gen"
)

func (s *Store) AskUser(ctx context.Context, key store.CommandKey, waitID string, request []byte, expiresAt time.Time) (result store.Wait, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		command, err := getCommand(ctx, tx, key.SessionID, key.CommandID, false)
		if err != nil {
			return err
		}
		if command.Key.Generation != key.Generation || command.Status != store.CommandAccepted && command.Status != store.CommandActive {
			return store.ErrStateConflict
		}
		if command.EffectID != "" {
			return store.ErrStateConflict
		}
		expiry := pgtype.Timestamptz{Time: expiresAt, Valid: !expiresAt.IsZero()}
		affected, err := q.InsertWait(ctx, gen.InsertWaitParams{SessionID: key.SessionID, WaitID: waitID, TurnID: key.TurnID, Generation: int64(key.Generation), Kind: string(store.WaitQuestion), RequestPayload: request, ExpiresAt: expiry})
		if err != nil {
			return err
		}
		if affected == 0 {
			existing, err := q.GetWait(ctx, gen.GetWaitParams{SessionID: key.SessionID, WaitID: waitID})
			if err != nil {
				return translateError(err)
			}
			if existing.TurnID != key.TurnID || uint64(existing.Generation) != key.Generation || existing.Kind != string(store.WaitQuestion) || !bytes.Equal(existing.RequestPayload, request) {
				return store.ErrConflict
			}
			result = waitFromRow(existing)
			return nil
		}
		if err := q.UpdateCommandApproval(ctx, gen.UpdateCommandApprovalParams{SessionID: key.SessionID, CommandID: key.CommandID, ApprovalID: pgText(waitID), ApprovalStatus: pgText(string(store.ApprovalPending))}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: key.CommandID, TurnID: key.TurnID, Type: "question_requested", ApprovalID: waitID, Approval: store.ApprovalPending, Payload: request}); err != nil {
			return err
		}
		result = store.Wait{ID: waitID, SessionID: key.SessionID, TurnID: key.TurnID, Generation: key.Generation, Kind: store.WaitQuestion, Status: store.WaitPending, RequestPayload: request, ExpiresAt: expiresAt}
		return nil
	})
	return result, err
}

func (s *Store) AnswerWait(ctx context.Context, key store.CommandKey, waitID string, response []byte) (result store.Wait, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		existing, err := q.GetWaitForUpdate(ctx, gen.GetWaitForUpdateParams{SessionID: key.SessionID, WaitID: waitID})
		if err != nil {
			return translateError(err)
		}
		if existing.TurnID != key.TurnID || uint64(existing.Generation) != key.Generation || existing.Kind != string(store.WaitQuestion) {
			return store.ErrStaleGeneration
		}
		if existing.Status == string(store.WaitAnswered) {
			if !bytes.Equal(existing.ResponsePayload, response) {
				return store.ErrConflict
			}
			result = waitFromRow(existing)
			return nil
		}
		if existing.Status != string(store.WaitPending) {
			return store.ErrStateConflict
		}
		if err := validateWaitCommand(ctx, tx, key); err != nil {
			return err
		}
		if err := q.UpdateWaitStatus(ctx, gen.UpdateWaitStatusParams{SessionID: key.SessionID, WaitID: waitID, Status: string(store.WaitAnswered), ResponsePayload: response}); err != nil {
			return err
		}
		if err := q.UpdateCommandApproval(ctx, gen.UpdateCommandApprovalParams{SessionID: key.SessionID, CommandID: key.CommandID, ApprovalID: pgText(waitID), ApprovalStatus: pgText(string(store.ApprovalAnswered))}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: key.CommandID, TurnID: key.TurnID, Type: "question_resolved", ApprovalID: waitID, EffectOutcome: store.OutcomeAnswered, Approval: store.ApprovalAnswered, Payload: response}); err != nil {
			return err
		}
		result = waitFromRow(existing)
		result.Status, result.ResponsePayload, result.ResolvedAt = store.WaitAnswered, response, time.Now()
		return nil
	})
	return result, err
}

func (s *Store) RejectWait(ctx context.Context, key store.CommandKey, waitID string) (result store.Wait, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		existing, err := q.GetWaitForUpdate(ctx, gen.GetWaitForUpdateParams{SessionID: key.SessionID, WaitID: waitID})
		if err != nil {
			return translateError(err)
		}
		if existing.TurnID != key.TurnID || uint64(existing.Generation) != key.Generation {
			return store.ErrStaleGeneration
		}
		if existing.Status == string(store.WaitRejected) {
			result = waitFromRow(existing)
			return nil
		}
		if existing.Status != string(store.WaitPending) {
			return store.ErrStateConflict
		}
		if err := validateWaitCommand(ctx, tx, key); err != nil {
			return err
		}
		if err := q.UpdateWaitStatus(ctx, gen.UpdateWaitStatusParams{SessionID: key.SessionID, WaitID: waitID, Status: string(store.WaitRejected)}); err != nil {
			return err
		}
		if err := q.UpdateCommandApproval(ctx, gen.UpdateCommandApprovalParams{SessionID: key.SessionID, CommandID: key.CommandID, ApprovalID: pgText(waitID), ApprovalStatus: pgText(string(store.ApprovalRejected))}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: key.CommandID, TurnID: key.TurnID, Type: "question_resolved", ApprovalID: waitID, EffectOutcome: store.OutcomeRejected, Approval: store.ApprovalRejected}); err != nil {
			return err
		}
		result = waitFromRow(existing)
		result.Status, result.ResolvedAt = store.WaitRejected, time.Now()
		return nil
	})
	return result, err
}

func (s *Store) ExpireWait(ctx context.Context, sessionID, waitID string) (result store.Wait, err error) {
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		existing, err := q.GetWaitForUpdate(ctx, gen.GetWaitForUpdateParams{SessionID: sessionID, WaitID: waitID})
		if err != nil {
			return translateError(err)
		}
		if existing.Status == string(store.WaitExpired) {
			result = waitFromRow(existing)
			return nil
		}
		if existing.Status != string(store.WaitPending) {
			return store.ErrStateConflict
		}
		commandID, err := q.GetCommandIDByTurn(ctx, gen.GetCommandIDByTurnParams{SessionID: sessionID, TurnID: existing.TurnID})
		if err != nil {
			return translateError(err)
		}
		if err := q.UpdateWaitStatus(ctx, gen.UpdateWaitStatusParams{SessionID: sessionID, WaitID: waitID, Status: string(store.WaitExpired)}); err != nil {
			return err
		}
		if err := q.UpdateCommandApproval(ctx, gen.UpdateCommandApprovalParams{SessionID: sessionID, CommandID: commandID, ApprovalID: pgText(waitID), ApprovalStatus: pgText(string(store.ApprovalExpired))}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: sessionID, Generation: uint64(existing.Generation), CommandID: commandID, TurnID: existing.TurnID, Type: "question_expired", ApprovalID: waitID, EffectOutcome: store.OutcomeUnknown, Approval: store.ApprovalExpired}); err != nil {
			return err
		}
		result = waitFromRow(existing)
		result.Status, result.ResolvedAt = store.WaitExpired, time.Now()
		return nil
	})
	return result, err
}

func validateWaitCommand(ctx context.Context, tx pgx.Tx, key store.CommandKey) error {
	q := gen.New(tx)
	session, err := q.GetSessionForUpdate(ctx, key.SessionID)
	if err != nil {
		return translateError(err)
	}
	if session.Status != string(store.SessionRunning) {
		return store.ErrSessionStopped
	}
	if uint64(session.Generation) != key.Generation {
		return store.ErrStaleGeneration
	}
	command, err := getCommand(ctx, tx, key.SessionID, key.CommandID, false)
	if err != nil {
		return err
	}
	if command.Key.TurnID != key.TurnID || command.Key.Generation != key.Generation || command.Status != store.CommandAccepted && command.Status != store.CommandActive {
		return store.ErrStateConflict
	}
	return nil
}

func (s *Store) GetWait(ctx context.Context, sessionID, waitID string) (store.Wait, error) {
	row, err := s.queries.GetWait(ctx, gen.GetWaitParams{SessionID: sessionID, WaitID: waitID})
	if err != nil {
		return store.Wait{}, translateError(err)
	}
	return waitFromRow(row), nil
}

func (s *Store) ListPendingWaits(ctx context.Context, limit int) ([]store.Wait, error) {
	if limit <= 0 || limit > 1000 {
		return nil, store.ErrResourceExhausted
	}
	rows, err := s.queries.PendingWaits(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	result := make([]store.Wait, 0, len(rows))
	for _, row := range rows {
		result = append(result, store.Wait{ID: row.WaitID, SessionID: row.SessionID, TurnID: row.TurnID, Generation: uint64(row.Generation), Kind: store.WaitKind(row.Kind), Status: store.WaitStatus(row.Status), RequestPayload: row.RequestPayload, ResponsePayload: row.ResponsePayload, ExpiresAt: row.ExpiresAt.Time, ResolvedAt: row.ResolvedAt.Time})
	}
	return result, nil
}

func (s *Store) ListExpiredWaits(ctx context.Context, limit int) ([]store.Wait, error) {
	if limit <= 0 || limit > 1000 {
		return nil, store.ErrResourceExhausted
	}
	rows, err := s.queries.ExpiredWaits(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	result := make([]store.Wait, 0, len(rows))
	for _, row := range rows {
		result = append(result, store.Wait{ID: row.WaitID, SessionID: row.SessionID, TurnID: row.TurnID, Generation: uint64(row.Generation), Kind: store.WaitKind(row.Kind), Status: store.WaitStatus(row.Status), RequestPayload: row.RequestPayload, ResponsePayload: row.ResponsePayload, ExpiresAt: row.ExpiresAt.Time, ResolvedAt: row.ResolvedAt.Time})
	}
	return result, nil
}

func waitFromRow(value any) store.Wait {
	switch row := value.(type) {
	case gen.GetWaitRow:
		return store.Wait{ID: row.WaitID, SessionID: row.SessionID, TurnID: row.TurnID, Generation: uint64(row.Generation), Kind: store.WaitKind(row.Kind), Status: store.WaitStatus(row.Status), RequestPayload: row.RequestPayload, ResponsePayload: row.ResponsePayload, ExpiresAt: row.ExpiresAt.Time, ResolvedAt: row.ResolvedAt.Time}
	case gen.GetWaitForUpdateRow:
		return store.Wait{ID: row.WaitID, SessionID: row.SessionID, TurnID: row.TurnID, Generation: uint64(row.Generation), Kind: store.WaitKind(row.Kind), Status: store.WaitStatus(row.Status), RequestPayload: row.RequestPayload, ResponsePayload: row.ResponsePayload, ExpiresAt: row.ExpiresAt.Time, ResolvedAt: row.ResolvedAt.Time}
	default:
		panic("unknown wait row type")
	}
}
