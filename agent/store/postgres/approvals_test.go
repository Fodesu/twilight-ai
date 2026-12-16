package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/felinics/twilight/agent/store"
)

func approvalAssignment(sessionID, turnID, effectID string, generation uint64) store.Assignment {
	value := assignment(sessionID, turnID, effectID, generation, store.ReplayForbidden)
	value.Kind = store.AssignmentTool
	value.ToolRef = "tool/shell/v1"
	value.Response = store.ApprovalRequired
	value.Placement = store.PlacementWorkspace
	return value
}

func TestApprovalLifecycleAndLateDecision(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	submit(t, "s1", "c1", "t1", 1, "needs approval")
	first := approvalAssignment("s1", "t1", "e1", 1)
	if _, err := testStore.DispatchEffect(ctx, first); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("unapproved Dispatch error = %v", err)
	}
	key := store.CommandKey{SessionID: "s1", CommandID: "c1", TurnID: "t1", Generation: 1}
	if _, err := testStore.RequestApproval(ctx, key, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RequestApproval(ctx, key, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RespondApproval(ctx, key, "a1", store.ApprovalApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RespondApproval(ctx, key, "a1", store.ApprovalApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.DispatchEffect(ctx, first); err != nil {
		t.Fatal(err)
	}
	claimed, err := testStore.ClaimEffect(ctx, first.Key, "w1", 30)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StartEffect(ctx, first.Key, "w1", claimed.LeaseToken, 1); err != nil {
		t.Fatal(err)
	}
	if err := testStore.CompleteBackend(ctx, first.Key, store.OutcomeSucceeded); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.SettleEffect(ctx, first.Key, "w1", claimed.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: key}); err != nil {
		t.Fatal(err)
	}

	submit(t, "s1", "c2", "t2", 1, "reject tool")
	secondKey := store.CommandKey{SessionID: "s1", CommandID: "c2", TurnID: "t2", Generation: 1}
	if _, err := testStore.RequestApproval(ctx, secondKey, "a2"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RespondApproval(ctx, secondKey, "a2", store.ApprovalRejected); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.DispatchEffect(ctx, approvalAssignment("s1", "t2", "e2", 1)); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("rejected Dispatch error = %v", err)
	}
	completed, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: secondKey})
	if err != nil || completed.Status != store.CommandFailed || completed.EffectOutcome != store.OutcomeRejected {
		t.Fatalf("rejected completion = %+v, %v", completed, err)
	}
	if _, err := testStore.RespondApproval(ctx, secondKey, "a2", store.ApprovalApproved); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("late approval error = %v", err)
	}

	submit(t, "s1", "c3", "t3", 1, "cancel approval")
	thirdKey := store.CommandKey{SessionID: "s1", CommandID: "c3", TurnID: "t3", Generation: 1}
	if _, err := testStore.RequestApproval(ctx, thirdKey, "a3"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.CancelCommand(ctx, thirdKey); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RespondApproval(ctx, thirdKey, "a3", store.ApprovalApproved); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("approval after cancel error = %v", err)
	}
	if _, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: thirdKey}); err != nil {
		t.Fatal(err)
	}
	projectAll(t, "s1")
	for commandID, expected := range map[string]struct {
		status   store.CommandStatus
		approval store.ApprovalStatus
	}{
		"c1": {store.CommandSucceeded, store.ApprovalApproved},
		"c2": {store.CommandFailed, store.ApprovalRejected},
		"c3": {store.CommandCancelled, store.ApprovalWithdrawn},
	} {
		projected, err := testStore.GetCommand(ctx, "s1", commandID)
		if err != nil || projected.Status != expected.status || projected.ApprovalStatus != expected.approval {
			t.Fatalf("projection %s = %+v, %v", commandID, projected, err)
		}
	}
	events, err := testStore.GetEvents(ctx, "s1", 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	approvalRequests := 0
	for _, event := range events.Events {
		if event.Type == "approval_requested" {
			approvalRequests++
			if event.ApprovalID == "" {
				t.Fatal("approval event missing approval ID")
			}
		}
	}
	if approvalRequests != 3 {
		t.Fatalf("approval_requested events = %d, want 3", approvalRequests)
	}
}

func TestApprovalStopAndSessionIsolation(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	if _, err := testStore.StartSession(ctx, "s2", "start-s2"); err != nil {
		t.Fatal(err)
	}
	submit(t, "s1", "c1", "t1", 1, "approved running")
	submit(t, "s2", "c2", "t2", 1, "pending elsewhere")
	firstKey := store.CommandKey{SessionID: "s1", CommandID: "c1", TurnID: "t1", Generation: 1}
	secondKey := store.CommandKey{SessionID: "s2", CommandID: "c2", TurnID: "t2", Generation: 1}
	if _, err := testStore.RequestApproval(ctx, firstKey, "a1"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RequestApproval(ctx, secondKey, "a2"); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RespondApproval(ctx, firstKey, "a1", store.ApprovalApproved); err != nil {
		t.Fatal(err)
	}
	effect := approvalAssignment("s1", "t1", "e1", 1)
	if _, err := testStore.DispatchEffect(ctx, effect); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.StopSession(ctx, "s1", 1, "stop-s1"); err != nil {
		t.Fatal(err)
	}
	other, err := testStore.GetSession(ctx, "s2")
	if err != nil || other.Status != store.SessionRunning {
		t.Fatalf("other Session changed = %+v, %v", other, err)
	}
	if _, err := testStore.RespondApproval(ctx, secondKey, "a2", store.ApprovalApproved); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.DispatchEffect(ctx, approvalAssignment("s2", "t2", "e2", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.RespondApproval(ctx, firstKey, "a1", store.ApprovalRejected); !errors.Is(err, store.ErrStateConflict) {
		t.Fatalf("late decision after Stop error = %v", err)
	}
}
