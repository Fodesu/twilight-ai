package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres/gen"
)

func (s *Store) RequestApproval(ctx context.Context, key store.CommandKey, approvalID string) (result store.Approval, err error) {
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
		affected, err := q.InsertApproval(ctx, gen.InsertApprovalParams{SessionID: key.SessionID, ApprovalID: approvalID, TurnID: key.TurnID, Generation: int64(key.Generation)})
		if err != nil {
			return err
		}
		if affected == 0 {
			existing, err := q.GetApproval(ctx, gen.GetApprovalParams{SessionID: key.SessionID, ApprovalID: approvalID})
			if err != nil {
				return translateError(err)
			}
			if existing.TurnID != key.TurnID || uint64(existing.Generation) != key.Generation {
				return store.ErrConflict
			}
			return approvalFromRow(existing.TurnID, uint64(existing.Generation), existing.Status, approvalID, &result)
		}
		if err := q.UpdateCommandApproval(ctx, gen.UpdateCommandApprovalParams{SessionID: key.SessionID, CommandID: key.CommandID, ApprovalID: pgText(approvalID), ApprovalStatus: pgText(string(store.ApprovalPending))}); err != nil {
			return err
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: key.CommandID, TurnID: key.TurnID, Type: "approval_requested", ApprovalID: approvalID, Approval: store.ApprovalPending}); err != nil {
			return err
		}
		result = store.Approval{ID: approvalID, TurnID: key.TurnID, Generation: key.Generation, Status: store.ApprovalPending}
		return nil
	})
	return result, err
}

func (s *Store) RespondApproval(ctx context.Context, key store.CommandKey, approvalID string, decision store.ApprovalStatus) (result store.Approval, err error) {
	if decision != store.ApprovalApproved && decision != store.ApprovalRejected {
		return result, store.ErrStateConflict
	}
	err = s.withTx(ctx, func(tx pgx.Tx) error {
		q := gen.New(tx)
		existing, err := q.GetApprovalForUpdate(ctx, gen.GetApprovalForUpdateParams{SessionID: key.SessionID, ApprovalID: approvalID})
		if err != nil {
			return translateError(err)
		}
		if existing.TurnID != key.TurnID || uint64(existing.Generation) != key.Generation {
			return store.ErrStaleGeneration
		}
		if existing.Status != string(store.ApprovalPending) {
			if existing.Status == string(decision) {
				result = store.Approval{ID: approvalID, TurnID: existing.TurnID, Generation: uint64(existing.Generation), Status: store.ApprovalStatus(existing.Status)}
				return nil
			}
			return store.ErrStateConflict
		}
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
		if err := q.UpdateApprovalStatus(ctx, gen.UpdateApprovalStatusParams{SessionID: key.SessionID, ApprovalID: approvalID, Status: string(decision)}); err != nil {
			return err
		}
		if err := q.UpdateCommandApproval(ctx, gen.UpdateCommandApprovalParams{SessionID: key.SessionID, CommandID: key.CommandID, ApprovalID: pgText(approvalID), ApprovalStatus: pgText(string(decision))}); err != nil {
			return err
		}
		outcome := store.EffectOutcome("")
		if decision == store.ApprovalRejected {
			outcome = store.OutcomeRejected
			if command.EffectID != "" {
				if err := q.RejectEffect(ctx, gen.RejectEffectParams{SessionID: key.SessionID, EffectID: command.EffectID}); err != nil {
					return err
				}
			}
		}
		if err := appendEvent(ctx, tx, store.DomainEvent{SessionID: key.SessionID, Generation: key.Generation, CommandID: key.CommandID, TurnID: key.TurnID, Type: "approval_resolved", ApprovalID: approvalID, EffectOutcome: outcome, Approval: decision}); err != nil {
			return err
		}
		result = store.Approval{ID: approvalID, TurnID: key.TurnID, Generation: key.Generation, Status: decision}
		return nil
	})
	return result, err
}

func approvalFromRow(turnID string, generation uint64, status, id string, result *store.Approval) error {
	*result = store.Approval{ID: id, TurnID: turnID, Generation: generation, Status: store.ApprovalStatus(status)}
	return nil
}
