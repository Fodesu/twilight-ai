package machine

import (
	"context"
	"testing"
	"time"

	"github.com/felinics/twilight/agent/store"
)

type expiredStore struct {
	wait        store.Wait
	advanceable []store.Wait
	unfinished  []store.CommandKey
}

func (s *expiredStore) ListAdvanceableWaits(context.Context, int) ([]store.Wait, error) {
	return s.advanceable, nil
}

func (s *expiredStore) ListUnfinishedCommands(context.Context, string, int) ([]store.CommandKey, error) {
	return s.unfinished, nil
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

func TestDirectorRecoversAnsweredWaitAndUnfinishedCommands(t *testing.T) {
	advanced := make(chan string, 2)
	worker := NewMachine(2, func(_ context.Context, sessionID string) error {
		advanced <- sessionID
		return nil
	})
	store := &expiredStore{
		advanceable: []store.Wait{{ID: "w1", SessionID: "s1", TurnID: "t1", Status: store.WaitAnswered}},
		unfinished:  []store.CommandKey{{SessionID: "s2", CommandID: "c2", TurnID: "t2", Generation: 1}},
	}
	director := &Director{Store: store, Waker: worker}
	ctx, stopWorker := context.WithCancel(context.Background())
	defer stopWorker()
	go func() { _ = worker.Run(ctx) }()
	if err := director.ScanRecoverable(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := director.ScanUnfinishedCommands(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"s1", "s2"} {
		select {
		case actual := <-advanced:
			if actual != expected {
				t.Fatalf("advanced session = %q, want %q", actual, expected)
			}
		case <-time.After(time.Second):
			t.Fatalf("missing wake for %s", expected)
		}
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
