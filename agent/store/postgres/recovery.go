package postgres

import (
	"context"
	"errors"

	"github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres/gen"
	"github.com/jackc/pgx/v5"
)

func (s *Store) ListUnfinishedCommands(ctx context.Context, sessionID string, limit int) ([]store.CommandKey, error) {
	if limit <= 0 || limit > 1000 {
		return nil, store.ErrResourceExhausted
	}
	if sessionID != "" {
		rows, err := s.queries.ListUnfinishedCommands(ctx, gen.ListUnfinishedCommandsParams{SessionID: sessionID, Limit: int32(limit)})
		if err != nil {
			return nil, err
		}
		result := make([]store.CommandKey, 0, len(rows))
		for _, row := range rows {
			result = append(result, store.CommandKey{SessionID: sessionID, CommandID: row.CommandID, TurnID: row.TurnID, Generation: uint64(row.Generation)})
		}
		return result, nil
	}
	rows, err := s.queries.ListAllUnfinishedCommands(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	result := make([]store.CommandKey, 0, len(rows))
	for _, row := range rows {
		result = append(result, store.CommandKey{SessionID: row.SessionID, CommandID: row.CommandID, TurnID: row.TurnID, Generation: uint64(row.Generation)})
	}
	return result, nil
}

func (s *Store) ListAdvanceableWaits(ctx context.Context, limit int) ([]store.Wait, error) {
	if limit <= 0 || limit > 1000 {
		return nil, store.ErrResourceExhausted
	}
	rows, err := s.queries.ListAdvanceableWaits(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	result := make([]store.Wait, 0, len(rows))
	for _, row := range rows {
		result = append(result, store.Wait{ID: row.WaitID, SessionID: row.SessionID, TurnID: row.TurnID, Generation: uint64(row.Generation), Kind: store.WaitKind(row.Kind), Status: store.WaitStatus(row.Status), RequestPayload: row.RequestPayload, ResponsePayload: row.ResponsePayload, ExpiresAt: row.ExpiresAt.Time, ResolvedAt: row.ResolvedAt.Time})
	}
	return result, nil
}

func (s *Store) AcquireMachine(ctx context.Context, sessionID, machineID string, generation uint64, leaseSeconds int) (store.MachineLease, error) {
	if leaseSeconds <= 0 {
		return store.MachineLease{}, store.ErrResourceExhausted
	}
	row, err := s.queries.AcquireMachine(ctx, gen.AcquireMachineParams{SessionID: sessionID, MachineID: machineID, Generation: int64(generation), Column4: int32(leaseSeconds)})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return store.MachineLease{}, store.ErrOwnershipLost
		}
		return store.MachineLease{}, translateError(err)
	}
	return store.MachineLease{SessionID: sessionID, MachineID: row.MachineID, Generation: uint64(row.Generation), LeaseToken: uint64(row.LeaseToken), LeaseUntil: row.LeaseUntil.Time}, nil
}

func (s *Store) RenewMachineLease(ctx context.Context, sessionID, machineID string, token uint64, leaseSeconds int) error {
	if leaseSeconds <= 0 {
		return store.ErrResourceExhausted
	}
	affected, err := s.queries.RenewMachineLease(ctx, gen.RenewMachineLeaseParams{SessionID: sessionID, MachineID: machineID, LeaseToken: int64(token), Column4: int32(leaseSeconds)})
	if err != nil {
		return err
	}
	if affected == 0 {
		return store.ErrOwnershipLost
	}
	return nil
}

func (s *Store) ReleaseMachine(ctx context.Context, sessionID, machineID string, token uint64) error {
	return s.queries.ReleaseMachine(ctx, gen.ReleaseMachineParams{SessionID: sessionID, MachineID: machineID, LeaseToken: int64(token)})
}

func (s *Store) GetMachineLease(ctx context.Context, sessionID string) (store.MachineLease, error) {
	row, err := s.queries.GetMachineLease(ctx, sessionID)
	if err != nil {
		return store.MachineLease{}, translateError(err)
	}
	return store.MachineLease{SessionID: sessionID, MachineID: row.MachineID, Generation: uint64(row.Generation), LeaseToken: uint64(row.LeaseToken), LeaseUntil: row.LeaseUntil.Time}, nil
}

func (s *Store) ListExpiredMachineLeases(ctx context.Context, limit int) ([]store.MachineLease, error) {
	if limit <= 0 || limit > 1000 {
		return nil, store.ErrResourceExhausted
	}
	rows, err := s.queries.ListExpiredMachineLeases(ctx, int32(limit))
	if err != nil {
		return nil, err
	}
	result := make([]store.MachineLease, 0, len(rows))
	for _, row := range rows {
		result = append(result, store.MachineLease{SessionID: row.SessionID, MachineID: row.MachineID, Generation: uint64(row.Generation), LeaseToken: uint64(row.LeaseToken), LeaseUntil: row.LeaseUntil.Time})
	}
	return result, nil
}
