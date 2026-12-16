// Package postgres implements distributed agent storage with explicit SQL transactions.
package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres/gen"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

// Store owns PostgreSQL-backed durable state.
type Store struct {
	pool    *pgxpool.Pool
	queries *gen.Queries
}

type dbtx = gen.DBTX

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, queries: gen.New(pool)}
}

func (s *Store) Close() {
	s.pool.Close()
}

func (s *Store) Migrate(ctx context.Context) error {
	entries, err := migrationFiles.ReadDir("migrations")
	if err != nil {
		return err
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	for _, entry := range entries {
		var version int
		if _, err := fmt.Sscanf(entry.Name(), "%d", &version); err != nil {
			return fmt.Errorf("migration %s: %w", entry.Name(), err)
		}
		raw, err := migrationFiles.ReadFile("migrations/" + entry.Name())
		if err != nil {
			return err
		}
		tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version=$1)", version).Scan(&exists); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if !exists {
			if _, err := tx.Exec(ctx, string(raw)); err != nil {
				_ = tx.Rollback(ctx)
				return fmt.Errorf("migration %s: %w", entry.Name(), err)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) withTx(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func appendEvent(ctx context.Context, tx pgx.Tx, event store.DomainEvent) error {
	if event.ID == "" {
		event.ID = uuid.NewString()
	}
	q := gen.New(tx)
	sequence, err := q.NextEventSequence(ctx, event.SessionID)
	if err != nil {
		return translateError(err)
	}
	return q.InsertDomainEvent(ctx, gen.InsertDomainEventParams{
		EventID: event.ID, SessionID: event.SessionID, Sequence: int64(sequence), Generation: int64(event.Generation),
		CommandID: pgText(event.CommandID), TurnID: pgText(event.TurnID), EffectID: pgText(event.EffectID),
		Type: event.Type, EffectOutcome: pgText(string(event.EffectOutcome)), ApprovalID: pgText(event.ApprovalID), ApprovalStatus: pgText(string(event.Approval)),
		Payload: event.Payload, Column13: nullableTime(event.OccurredAt),
	})
}

func pgText(value string) pgtype.Text {
	return pgtype.Text{String: value, Valid: value != ""}
}

func nullableTime(value time.Time) pgtype.Timestamptz {
	return pgtype.Timestamptz{Time: value, Valid: !value.IsZero()}
}

func translateError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return store.ErrNotFound
	}
	return err
}
