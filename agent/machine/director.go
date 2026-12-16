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

// Run scans for expired waits until the context is cancelled.
func (d *Director) Run(ctx context.Context) error {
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
