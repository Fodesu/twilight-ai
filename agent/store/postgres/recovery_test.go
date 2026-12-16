package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/felinics/twilight/agent/store"
)

func TestMachineLeaseAndRecoveryQueries(t *testing.T) {
	ctx := context.Background()
	startSession(t, "s1")
	lease, err := testStore.AcquireMachine(ctx, "s1", "m1", 1, 30)
	if err != nil || lease.LeaseToken != 1 {
		t.Fatalf("AcquireMachine = %+v, %v", lease, err)
	}
	if _, err := testStore.AcquireMachine(ctx, "s1", "m2", 1, 30); !errors.Is(err, store.ErrOwnershipLost) {
		t.Fatalf("second AcquireMachine error = %v", err)
	}
	if err := testStore.RenewMachineLease(ctx, "s1", "m1", lease.LeaseToken-1, 30); !errors.Is(err, store.ErrOwnershipLost) {
		t.Fatalf("renew with stale token error = %v", err)
	}
	if err := testStore.RenewMachineLease(ctx, "s1", "m1", lease.LeaseToken, 30); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(ctx, "UPDATE agent_machines SET lease_until=now()-interval '1 second' WHERE session_id='s1'"); err != nil {
		t.Fatal(err)
	}
	taken, err := testStore.AcquireMachine(ctx, "s1", "m2", 1, 30)
	if err != nil || taken.MachineID != "m2" || taken.LeaseToken != 2 {
		t.Fatalf("expired takeover = %+v, %v", taken, err)
	}
	if err := testStore.ReleaseMachine(ctx, "s1", "m2", taken.LeaseToken); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.GetMachineLease(ctx, "s1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("lease after release error = %v", err)
	}

	submit(t, "s1", "c1", "t1", 1, "recover me")
	key := store.CommandKey{SessionID: "s1", CommandID: "c1", TurnID: "t1", Generation: 1}
	if _, err := testStore.AskUser(ctx, key, "w1", []byte("question"), time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := testStore.AnswerWait(ctx, key, "w1", []byte("answer")); err != nil {
		t.Fatal(err)
	}
	waits, err := testStore.ListAdvanceableWaits(ctx, 10)
	if err != nil || len(waits) != 1 || waits[0].ID != "w1" {
		t.Fatalf("advanceable waits = %+v, %v", waits, err)
	}
	commands, err := testStore.ListUnfinishedCommands(ctx, "", 10)
	if err != nil || len(commands) != 1 || commands[0].CommandID != "c1" {
		t.Fatalf("unfinished commands = %+v, %v", commands, err)
	}
	if _, err := testStore.CompleteCommand(ctx, store.CompleteCommandParams{Key: key}); err != nil {
		t.Fatal(err)
	}
	waits, err = testStore.ListAdvanceableWaits(ctx, 10)
	if err != nil || len(waits) != 0 {
		t.Fatalf("advanceable waits after completion = %+v, %v", waits, err)
	}
	commands, err = testStore.ListUnfinishedCommands(ctx, "", 10)
	if err != nil || len(commands) != 0 {
		t.Fatalf("unfinished commands after completion = %+v, %v", commands, err)
	}
}
