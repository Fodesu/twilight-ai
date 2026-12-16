// Package machine coordinates session activation and wait expiry.
package machine

import (
	"context"
	"errors"
	"time"

	"github.com/felinics/twilight/agent/store"
)

// WaitStore is the durable wait authority used by Director.
type WaitStore interface {
	ListExpiredWaits(context.Context, int) ([]store.Wait, error)
	ExpireWait(context.Context, string, string) (store.Wait, error)
	ListAdvanceableWaits(context.Context, int) ([]store.Wait, error)
	ListUnfinishedCommands(context.Context, string, int) ([]store.CommandKey, error)
}

// Waker requests session activation.
type Waker interface {
	Wake(context.Context, string) error
}

// Director expires durable waits and wakes their Sessions.
type Director struct {
	Store    WaitStore
	Waker    Waker
	Interval time.Duration
	Batch    int
}

// ScanRecoverable wakes Sessions whose waits already have an outcome.
func (d *Director) ScanRecoverable(ctx context.Context) error {
	batch := d.Batch
	if batch <= 0 {
		batch = 100
	}
	waits, err := d.Store.ListAdvanceableWaits(ctx, batch)
	if err != nil {
		return err
	}
	sessions := make(map[string]struct{})
	for _, wait := range waits {
		sessions[wait.SessionID] = struct{}{}
	}
	for sessionID := range sessions {
		if err := d.Waker.Wake(ctx, sessionID); err != nil {
			return err
		}
	}
	return nil
}

// ScanUnfinishedCommands restores activation after a lost wake or restart.
func (d *Director) ScanUnfinishedCommands(ctx context.Context) error {
	batch := d.Batch
	if batch <= 0 {
		batch = 100
	}
	commands, err := d.Store.ListUnfinishedCommands(ctx, "", batch)
	if err != nil {
		return err
	}
	sessions := make(map[string]struct{})
	for _, command := range commands {
		sessions[command.SessionID] = struct{}{}
	}
	for sessionID := range sessions {
		if err := d.Waker.Wake(ctx, sessionID); err != nil {
			return err
		}
	}
	return nil
}

// Run restores activation and periodically expires waits.
func (d *Director) Run(ctx context.Context) error {
	if err := d.ScanUnfinishedCommands(ctx); err != nil {
		return err
	}
	interval := d.Interval
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := d.ScanExpired(ctx); err != nil {
				return err
			}
			if err := d.ScanRecoverable(ctx); err != nil {
				return err
			}
		}
	}
}

// ScanExpired expires one batch and wakes each affected Session.
func (d *Director) ScanExpired(ctx context.Context) error {
	batch := d.Batch
	if batch <= 0 {
		batch = 100
	}
	waits, err := d.Store.ListExpiredWaits(ctx, batch)
	if err != nil {
		return err
	}
	for _, wait := range waits {
		if _, err := d.Store.ExpireWait(ctx, wait.SessionID, wait.ID); err != nil && !errors.Is(err, store.ErrStateConflict) {
			return err
		}
		if err := d.Waker.Wake(ctx, wait.SessionID); err != nil {
			return err
		}
	}
	return nil
}
