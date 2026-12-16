package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/felinics/twilight/agent/store"
)

var (
	testPool  *pgxpool.Pool
	testStore *Store
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:16-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env: map[string]string{
				"POSTGRES_USER":     "test",
				"POSTGRES_PASSWORD": "test",
				"POSTGRES_DB":       "agent",
			},
			WaitingFor: wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
		},
		Started: true,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "PostgreSQL container unavailable: %v\n", err)
		os.Exit(0)
	}
	host, err := container.Host(ctx)
	if err != nil {
		panic(err)
	}
	port, err := container.MappedPort(ctx, "5432")
	if err != nil {
		panic(err)
	}
	dsn := fmt.Sprintf("postgres://test:test@%s:%s/agent?sslmode=disable", host, port.Port())
	testPool, err = pgxpool.New(ctx, dsn)
	if err != nil {
		panic(err)
	}
	testStore = New(testPool)
	if err := testStore.Migrate(ctx); err != nil {
		panic(err)
	}
	if err := testStore.Migrate(ctx); err != nil {
		panic(err)
	}
	code := m.Run()
	testPool.Close()
	_ = container.Terminate(context.Background())
	os.Exit(code)
}

func resetStore(t *testing.T) {
	t.Helper()
	if _, err := testPool.Exec(context.Background(), "TRUNCATE sessions CASCADE"); err != nil {
		t.Fatal(err)
	}
}

func startSession(t *testing.T, id string) store.Session {
	t.Helper()
	resetStore(t)
	session, err := testStore.StartSession(context.Background(), id, "start-"+id)
	if err != nil {
		t.Fatal(err)
	}
	return session
}

func submit(t *testing.T, sessionID, commandID, turnID string, generation uint64, text string) store.Command {
	t.Helper()
	command, err := testStore.SubmitCommand(context.Background(), store.SubmitCommandParams{
		Key: store.CommandKey{SessionID: sessionID, CommandID: commandID, TurnID: turnID, Generation: generation}, Text: text,
	})
	if err != nil {
		t.Fatal(err)
	}
	return command
}

func assignment(sessionID, turnID, effectID string, generation uint64, replay store.ReplayPolicy) store.Assignment {
	return store.Assignment{
		Key:  store.EffectKey{SessionID: sessionID, TurnID: turnID, EffectID: effectID, Generation: generation},
		Kind: store.AssignmentModel, ModelRef: "model/test", CanonicalPayload: []byte(`{"input":"hello"}`),
		PayloadDigest: "sha256:test", Replay: replay,
	}
}

func TestCommandOutboxAndProjection(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	if _, err := testStore.StartSession(ctx, "s1", "start-s1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartSession(ctx, "s1", "different-request"); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("second StartSession error = %v", err)
	}
	submit(t, "s1", "c1", "t1", 1, "hello")
	submit(t, "s1", "c1", "t1", 1, "hello")
	if _, err := testStore.SubmitCommand(ctx, store.SubmitCommandParams{
		Key: store.CommandKey{SessionID: "s1", CommandID: "c1", TurnID: "t1", Generation: 1}, Text: "different",
	}); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("different payload error = %v", err)
	}
	pending, err := testStore.PendingOutbox(ctx, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending outbox = %+v, %v", pending, err)
	}
	if err := testStore.MarkOutboxSent(ctx, "s1", "c1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, "UPDATE outbox SET state='unsent' WHERE session_id='s1' AND command_id='c1'"); err != nil {
		t.Fatal(err)
	}
	pending, err = testStore.PendingOutbox(ctx, 10)
	if err != nil || len(pending) != 1 {
		t.Fatalf("outbox after publisher crash = %+v, %v", pending, err)
	}
	if err := testStore.MarkOutboxSent(ctx, "s1", "c1"); err != nil {
		t.Fatal(err)
	}
	if err := testStore.MarkPublished(ctx, "s1", "c1"); err != nil {
		t.Fatal(err)
	}
	if err := testStore.MarkPublished(ctx, "s1", "c1"); err != nil {
		t.Fatal(err)
	}

	effect := assignment("s1", "t1", "e1", 1, store.ReplayAllowed)
	if _, err := testStore.DispatchEffect(ctx, effect); err != nil {
		t.Fatal(err)
	}
	claimed, err := testStore.ClaimEffect(ctx, effect.Key, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartEffect(ctx, effect.Key, "w1", claimed.LeaseToken, 2); err != nil {
		t.Fatal(err)
	}
	if err := testStore.CompleteBackend(ctx, effect.Key, store.OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	settled, err := testStore.SettleEffect(ctx, effect.Key, "w1", claimed.LeaseToken)
	if err != nil || settled.Outcome.Result != store.OutcomeSucceeded {
		t.Fatalf("settled = %+v, %v", settled, err)
	}
	completed, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: store.CommandKey{SessionID: "s1", CommandID: "c1", TurnID: "t1", Generation: 1}})
	if err != nil || completed.Status != store.CommandSucceeded {
		t.Fatalf("completed = %+v, %v", completed, err)
	}
	projectAll(t, "s1")
	projected, err := testStore.GetCommand(ctx, "s1", "c1")
	if err != nil || projected.Status != store.CommandSucceeded || projected.EffectOutcome != store.OutcomeSucceeded {
		t.Fatalf("projected = %+v, %v", projected, err)
	}
	events, err := testStore.GetEvents(ctx, "s1", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	for i, event := range events.Events {
		if event.Sequence != uint64(i+1) {
			t.Fatalf("event %d sequence = %d", i, event.Sequence)
		}
	}
	if len(events.Events) != 5 {
		t.Fatalf("events = %d, want 5", len(events.Events))
	}
	if err := testStore.ResetProjection(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.GetCommand(ctx, "s1", "c1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("projection after reset error = %v", err)
	}
	projectAll(t, "s1")
	projected, err = testStore.GetCommand(ctx, "s1", "c1")
	if err != nil || projected.Status != store.CommandSucceeded {
		t.Fatalf("rebuilt projection = %+v, %v", projected, err)
	}
}

func projectAll(t *testing.T, sessionID string) {
	t.Helper()
	for {
		applied, err := testStore.ProjectNext(context.Background(), sessionID)
		if err != nil {
			t.Fatal(err)
		}
		if !applied {
			return
		}
	}
}

func TestCancelStopResumeAndIsolation(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	if _, err := testStore.StartSession(ctx, "s2", "start-s2"); err != nil {
		t.Fatal(err)
	}
	submit(t, "s1", "c1", "t1", 1, "cancel before dispatch")
	submit(t, "s2", "c2", "t2", 1, "stop while running")
	cancelled, err := testStore.CancelCommand(ctx, store.CommandKey{SessionID: "s1", CommandID: "c1", TurnID: "t1", Generation: 1})
	if err != nil || cancelled.Status != store.CommandCancelling {
		t.Fatalf("CancelCommand = %+v, %v", cancelled, err)
	}
	completed, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: cancelled.Key})
	if err != nil || completed.Status != store.CommandCancelled || completed.EffectOutcome != store.OutcomeAborted {
		t.Fatalf("cancel before dispatch completion = %+v, %v", completed, err)
	}
	cancelledEffect := assignment("s1", "t1", "e1", 1, store.ReplayAllowed)
	if _, err := testStore.DispatchEffect(ctx, cancelledEffect); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("dispatch after cancelled Turn error = %v", err)
	}
	effect := assignment("s2", "t2", "e2", 1, store.ReplayAllowed)
	if _, err := testStore.DispatchEffect(ctx, effect); err != nil {
		t.Fatal(err)
	}
	claimed, err := testStore.ClaimEffect(ctx, effect.Key, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartEffect(ctx, effect.Key, "w1", claimed.LeaseToken, 2); err != nil {
		t.Fatal(err)
	}
	stopped, err := testStore.StopSession(ctx, "s2", 1, "stop-s2")
	if err != nil || stopped.Generation != 2 {
		t.Fatalf("StopSession = %+v, %v", stopped, err)
	}
	current, err := testStore.GetEffect(ctx, effect.Key)
	if err != nil || !current.CancelRequested {
		t.Fatalf("effect after StopSession = %+v, %v", current, err)
	}
	if _, err := testStore.SubmitCommand(ctx, store.SubmitCommandParams{
		Key: store.CommandKey{SessionID: "s2", CommandID: "new", TurnID: "new-turn", Generation: 2}, Text: "rejected",
	}); !errors.Is(err, store.ErrSessionStopped) {
		t.Fatalf("submit while stopped error = %v", err)
	}
	resumed, err := testStore.ResumeSession(ctx, "s2", 2, "resume-s2")
	if err != nil || resumed.Generation != 3 {
		t.Fatalf("ResumeSession = %+v, %v", resumed, err)
	}
	submit(t, "s2", "c3", "t3", 3, "new work")
	other, err := testStore.GetSession(ctx, "s1")
	if err != nil || other.Generation != 1 || other.Status != store.SessionRunning {
		t.Fatalf("other Session changed = %+v, %v", other, err)
	}
}

func TestLeaseReplayAndUnknown(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	submit(t, "s1", "c1", "t1", 1, "replayable")
	submit(t, "s1", "c2", "t2", 1, "not replayable")
	first := assignment("s1", "t1", "e1", 1, store.ReplayAllowed)
	if _, err := testStore.DispatchEffect(ctx, first); err != nil {
		t.Fatal(err)
	}
	claimed, err := testStore.ClaimEffect(ctx, first.Key, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartEffect(ctx, first.Key, "w1", claimed.LeaseToken, 2); err != nil {
		t.Fatal(err)
	}
	if err := testStore.LoseBackend(ctx, first.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, "UPDATE effects SET lease_until=now()-interval '1 second' WHERE session_id='s1' AND effect_id='e1'"); err != nil {
		t.Fatal(err)
	}
	second, err := testStore.ClaimEffect(ctx, first.Key, "w2", 30)
	if err != nil {
		t.Fatal(err)
	}
	if err := testStore.RenewEffectLease(ctx, first.Key, "w2", second.LeaseToken-1, 30); !errors.Is(err, store.ErrOwnershipLost) {
		t.Fatalf("renew with stale token error = %v", err)
	}
	if err := testStore.RenewEffectLease(ctx, first.Key, "w2", second.LeaseToken, 30); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartEffect(ctx, first.Key, "w1", claimed.LeaseToken, 2); !errors.Is(err, store.ErrOwnershipLost) {
		t.Fatalf("stale StartEffect error = %v", err)
	}
	running, err := testStore.StartEffect(ctx, first.Key, "w2", second.LeaseToken, 2)
	if err != nil || running.Attempts != 2 {
		t.Fatalf("replayed execution = %+v, %v", running, err)
	}
	if err := testStore.LoseBackend(ctx, first.Key); err != nil {
		t.Fatal(err)
	}
	if err := testStore.ReleaseEffectOwner(ctx, first.Key, "w1"); err != nil {
		t.Fatal(err)
	}
	unknown, err := testStore.SettleUnknown(ctx, first.Key, "w2", second.LeaseToken, 2)
	if err != nil || unknown.Outcome.Result != store.OutcomeUnknown {
		t.Fatalf("unknown = %+v, %v", unknown, err)
	}

	secondEffect := assignment("s1", "t2", "e2", 1, store.ReplayForbidden)
	if _, err := testStore.DispatchEffect(ctx, secondEffect); err != nil {
		t.Fatal(err)
	}
	claimed, err = testStore.ClaimEffect(ctx, secondEffect.Key, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartEffect(ctx, secondEffect.Key, "w1", claimed.LeaseToken, 2); err != nil {
		t.Fatal(err)
	}
	if err := testStore.LoseBackend(ctx, secondEffect.Key); err != nil {
		t.Fatal(err)
	}
	if err := testStore.ReleaseEffectOwner(ctx, secondEffect.Key, "w1"); err != nil {
		t.Fatal(err)
	}
	claimed, err = testStore.ClaimEffect(ctx, secondEffect.Key, "w2", 30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartEffect(ctx, secondEffect.Key, "w2", claimed.LeaseToken, 2); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("forbidden replay error = %v", err)
	}
	if _, err := testStore.SettleUnknown(ctx, secondEffect.Key, "w2", claimed.LeaseToken, 2); err != nil {
		t.Fatal(err)
	}
}
