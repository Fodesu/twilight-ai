package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/felinics/twilight/agentcore/artifact"
	"github.com/felinics/twilight/agentcore/artifact/artifacttest"
	executionstore "github.com/felinics/twilight/agentcore/executor/store"
	"github.com/felinics/twilight/agentcore/executor/store/storetest"
	"github.com/felinics/twilight/agentcore/session/filestore"
	"github.com/felinics/twilight/agentcore/turn/effect"
)

type seededExecutions struct{ Executions }

func (s seededExecutions) Seed(ctx context.Context, state executionstore.Execution) error {
	commits, err := executionstore.SeedCommits(state, s.now().UnixMilli())
	if err != nil {
		return err
	}
	key := state.Assignment.Key()
	return transact(ctx, s.Records, "executions", key, func(r *executionRecord, exists bool) (bool, error) {
		if exists {
			return false, fmt.Errorf("execution already exists")
		}
		r.Key, r.Commits = key, commits
		if state.State != effect.ExecutionAborted && state.Lease.Owner != "" {
			r.Lease = state.Lease
			r.Lease.Key = key
		}
		return true, nil
	})
}

func TestDurableExecutionFeatures(t *testing.T) {
	storetest.Run(t, func(t *testing.T) storetest.Fixture {
		now := time.Now()
		s := Executions{Records: Records{Root: t.TempDir()}, Clock: func() time.Time { return now }}
		return storetest.Fixture{Store: seededExecutions{s}, Reopen: func(*testing.T) executionstore.Store { return seededExecutions{s} }, Advance: func(d time.Duration) { now = now.Add(d) }}
	})
}

func TestDurableArtifactFeatures(t *testing.T) {
	artifacttest.Run(t, func(t *testing.T) artifacttest.Fixture {
		root := t.TempDir()
		s := Artifacts{Records: Records{Root: root}}
		now := time.Now()
		return artifacttest.Fixture{Bindings: s, Ledger: s, Advance: func(d time.Duration) { now = now.Add(d) }, NewContent: func(t *testing.T, authority artifact.Authority) artifact.ContentStore {
			content, err := filestore.NewContentStore(root, authority, filestore.ContentStoreOptions{Now: func() time.Time { return now }, EphemeralTTL: time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			return content
		}}
	})
}
