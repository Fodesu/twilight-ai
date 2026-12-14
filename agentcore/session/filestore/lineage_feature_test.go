package filestore

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/felinics/twilight/agentcore/jsonstable"
	"github.com/felinics/twilight/agentcore/ledger"
	"github.com/felinics/twilight/agentcore/session"
)

func TestLineageUsesParentEdgesWhenStoredPathIsStale(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	parent, err := store.Create(ctx, session.CreateRequest{SessionID: "parent", CreatedAtUnixMilli: 1})
	if err != nil {
		t.Fatal(err)
	}
	writer, err := store.Open(ctx, "parent", session.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	commit, err := writer.Append(ctx, ledger.Proposal{CommitID: "c1", Batches: []ledger.EventBatch{{
		Domain: ledger.Domain{Name: "chat"},
		Events: []ledger.Event{{Type: "twilight/x/message", Payload: jsonstable.MustParse(`{"text":"hello"}`)}},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatal(err)
	}
	_, err = store.Create(ctx, session.CreateRequest{SessionID: "child", CreatedAtUnixMilli: 2, Fork: &session.ForkOrigin{Session: "parent", Seq: commit.Seq}})
	if err != nil {
		t.Fatal(err)
	}

	var childRoot ownerRecord
	raw, err := os.ReadFile(store.rootPath("child"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &childRoot); err != nil {
		t.Fatal(err)
	}
	childRoot.Path[0].From++ // syntactically valid, inconsistent with the edge chain
	raw, err = json.Marshal(childRoot)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeAtomic(store.rootPath("child"), raw); err != nil {
		t.Fatal(err)
	}

	// A fresh adapter rebuilds its reference index from parent edges. Reads
	// also reconstruct the path instead of trusting the stale root cache.
	reopened, err := New(root)
	if err != nil {
		t.Fatal(err)
	}
	page, err := reopened.ReadCommits(ctx, session.CommitReadRequest{SessionID: "child"})
	if err != nil || len(page.Commits) != 1 || page.Commits[0].CommitID != "c1" {
		t.Fatalf("child history = %+v, %v", page.Commits, err)
	}
	if err := reopened.RemoveSegment(ctx, parent.ID); !session.IsCode(err, session.ErrReferenced) {
		t.Fatalf("remove parent = %v, want referenced", err)
	}
	if _, err := reopened.Header(ctx, "child"); err != nil {
		t.Fatalf("child header = %v", err)
	}
	if _, err := reopened.Delete(ctx, "child"); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Delete(ctx, "parent"); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := reopened.SpanBound(ctx, parent.ID); err != nil || ok {
		t.Fatalf("parent bound after child deletion = %v, %v", ok, err)
	}
}
