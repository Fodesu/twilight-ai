package machine

import (
	"context"
	"testing"
	"time"

	"github.com/felinics/twilight/agent/store"
)

type expiredStore struct {
	wait store.Wait
}

func (s *expiredStore) ListExpiredWaits(context.Context, int) ([]store.Wait, error) {
	return []store.Wait{s.wait}, nil
}

func (s *expiredStore) ExpireWait(_ context.Context, sessionID, waitID string) (store.Wait, error) {
	if sessionID != s.wait.SessionID || waitID != s.wait.ID {
		return store.Wait{}, store.ErrNotFound
	}
	s.wait.Status = store.WaitExpired
	return s.wait, nil
}

func TestDirectorExpiresWaitAndWakesMachine(t *testing.T) {
	wait := store.Wait{ID: "w1", SessionID: "s1", TurnID: "t1", Generation: 1, Kind: store.WaitQuestion, Status: store.WaitPending}
	waitStore := &expiredStore{wait: wait}
	advanced := make(chan string, 1)
	worker := NewMachine(1, func(_ context.Context, sessionID string) error {
		advanced <- sessionID
		return nil
	})
	director := &Director{Store: waitStore, Waker: worker, Interval: time.Millisecond}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	go func() { _ = worker.Run(ctx) }()
	if err := director.ScanExpired(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case sessionID := <-advanced:
		if sessionID != "s1" {
			t.Fatalf("advanced session = %q", sessionID)
		}
	case <-ctx.Done():
		t.Fatal("machine was not woken after expiry")
	}
	if waitStore.wait.Status != store.WaitExpired {
		t.Fatalf("wait status = %q", waitStore.wait.Status)
	}
}

func TestDirectorRunStopsOnCancellation(t *testing.T) {
	worker := NewMachine(1, func(context.Context, string) error { return nil })
	director := &Director{Store: &expiredStore{}, Waker: worker, Interval: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = director.Run(ctx)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Director.Run did not stop")
	}
}
