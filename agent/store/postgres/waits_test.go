package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/felinics/twilight/agent/store"
)

func TestAskUserAnswerAndProjection(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	key := submit(t, "s1", "c1", "t1", 1, "ask environment").Key
	question := []byte(`{"question":"Which environment?"}`)
	if _, err := testStore.AskUser(ctx, key, "w1", question, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.AskUser(ctx, key, "w1", question, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	pending, err := testStore.ListPendingWaits(ctx, 10)
	if err != nil || len(pending) != 1 || pending[0].ID != "w1" || pending[0].SessionID != "s1" {
		t.Fatalf("pending waits = %+v, %v", pending, err)
	}
	answered, err := testStore.AnswerWait(ctx, key, "w1", []byte("staging"))
	if err != nil || answered.Status != store.WaitAnswered {
		t.Fatalf("AnswerWait = %+v, %v", answered, err)
	}
	if _, err := testStore.AnswerWait(ctx, key, "w1", []byte("staging")); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.AnswerWait(ctx, key, "w1", []byte("production")); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("different answer error = %v", err)
	}
	stored, err := testStore.GetWait(ctx, "s1", "w1")
	if err != nil || stored.Status != store.WaitAnswered || string(stored.ResponsePayload) != "staging" {
		t.Fatalf("stored wait = %+v, %v", stored, err)
	}
	completed, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: key})
	if err != nil || completed.Status != store.CommandSucceeded || completed.EffectOutcome != store.OutcomeAnswered {
		t.Fatalf("completed = %+v, %v", completed, err)
	}
	projectAll(t, "s1")
	projected, err := testStore.GetCommand(ctx, "s1", "c1")
	if err != nil || projected.ApprovalStatus != store.ApprovalAnswered {
		t.Fatalf("projection = %+v, %v", projected, err)
	}
	events, err := testStore.GetEvents(ctx, "s1", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	foundResponse := false
	for _, event := range events.Events {
		if event.Type == "question_resolved" && event.ApprovalID == "w1" && string(event.Payload) == "staging" {
			foundResponse = true
		}
	}
	if !foundResponse {
		t.Fatal("question response event missing answer payload")
	}
}

func TestWaitCancelStopAndIsolation(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	if _, err := testStore.StartSession(ctx, "s2", "start-s2"); err != nil {
		t.Fatal(err)
	}
	first := submit(t, "s1", "c1", "t1", 1, "first question").Key
	second := submit(t, "s2", "c2", "t2", 1, "second question").Key
	if _, err := testStore.AskUser(ctx, first, "w1", []byte("one"), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.AskUser(ctx, second, "w2", []byte("two"), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.CancelCommand(ctx, first); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.AnswerWait(ctx, first, "w1", []byte("late")); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("late answer after cancel error = %v", err)
	}
	if _, err := testStore.AnswerWait(ctx, second, "w2", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	other, err := testStore.GetSession(ctx, "s2")
	if err != nil || other.Status != store.SessionRunning {
		t.Fatalf("other Session changed = %+v, %v", other, err)
	}
	if _, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: first}); err != nil {
		t.Fatal(err)
	}
	projectAll(t, "s1")
	projected, err := testStore.GetCommand(ctx, "s1", "c1")
	if err != nil || projected.Status != store.CommandCancelled || projected.ApprovalStatus != store.ApprovalWithdrawn {
		t.Fatalf("cancelled projection = %+v, %v", projected, err)
	}
}

func TestWaitExpiryAndLateAnswer(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	key := submit(t, "s1", "c1", "t1", 1, "expiring question").Key
	if _, err := testStore.AskUser(ctx, key, "w1", []byte("expiry"), time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	expired, err := testStore.ListExpiredWaits(ctx, 10)
	if err != nil || len(expired) != 1 || expired[0].ID != "w1" {
		t.Fatalf("expired waits = %+v, %v", expired, err)
	}
	if _, err := testStore.ExpireWait(ctx, "s1", "w1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.ExpireWait(ctx, "s1", "w1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.AnswerWait(ctx, key, "w1", []byte("late")); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("late answer after expiry error = %v", err)
	}
	completed, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: key})
	if err != nil || completed.Status != store.CommandFailed || completed.EffectOutcome != store.OutcomeUnknown {
		t.Fatalf("expired completion = %+v, %v", completed, err)
	}
	projectAll(t, "s1")
	projected, err := testStore.GetCommand(ctx, "s1", "c1")
	if err != nil || projected.ApprovalStatus != store.ApprovalExpired {
		t.Fatalf("expired projection = %+v, %v", projected, err)
	}
}

func TestUserInputCannotBypassWait(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	effect := assignment("s1", "t1", "e1", 1, store.ReplayForbidden)
	effect.Kind = store.AssignmentTool
	effect.ToolRef = "tool/ask_user/v1"
	effect.Response = store.UserInputRequired
	submit(t, "s1", "c1", "t1", 1, "must wait")
	if _, err := testStore.DispatchEffect(ctx, effect); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("direct ask_user Dispatch error = %v", err)
	}
}
