package storage

import (
	"context"
	"fmt"
	"slices"
	"time"

	executionstore "github.com/felinics/twilight/agentcore/executor/store"
	"github.com/felinics/twilight/agentcore/ledger"
	"github.com/felinics/twilight/agentcore/turn/effect"
)

type Executions struct {
	Records
	Clock func() time.Time
}

func (s Executions) now() time.Time {
	if s.Clock != nil {
		return s.Clock()
	}
	return time.Now()
}

type executionRecord struct {
	Key     effect.AssignmentKey `json:"key"`
	Commits []ledger.Commit      `json:"commits"`
	Lease   executionstore.Lease `json:"lease"`
}

func (r *executionRecord) head() ledger.Head {
	return ledger.Head{Next: ledger.CommitSeq(len(r.Commits))}
}
func (r *executionRecord) execution() (executionstore.Execution, error) {
	var state executionstore.ExecutionState
	for i := range r.Commits {
		var err error
		state, err = executionstore.Fold(state, &r.Commits[i])
		if err != nil {
			return executionstore.Execution{}, err
		}
	}
	return executionstore.Execution{ExecutionState: state, Lease: r.Lease}, nil
}

func (s Executions) Load(ctx context.Context, key effect.AssignmentKey) (value executionstore.Execution, head ledger.Head, ok bool, err error) {
	err = transact(ctx, s.Records, "executions", key, func(r *executionRecord, exists bool) (bool, error) {
		ok = exists && len(r.Commits) > 0
		if !ok {
			return false, nil
		}
		var foldErr error
		value, foldErr = r.execution()
		head = r.head()
		return false, foldErr
	})
	return
}
func (s Executions) Read(ctx context.Context, key effect.AssignmentKey, from ledger.CommitSeq) (commits []ledger.Commit, head ledger.Head, err error) {
	err = transact(ctx, s.Records, "executions", key, func(r *executionRecord, _ bool) (bool, error) {
		head = r.head()
		if from < head.Next {
			commits = slices.Clone(r.Commits[from:])
		}
		return false, nil
	})
	return
}
func (s Executions) Append(ctx context.Context, lease executionstore.Lease, key effect.AssignmentKey, c ledger.Commit) error {
	return transact(ctx, s.Records, "executions", key, func(r *executionRecord, _ bool) (bool, error) {
		for _, old := range r.Commits {
			if old.CommitID == c.CommitID {
				return false, executionstore.ErrAlreadyApplied
			}
		}
		if c.Seq != r.head().Next {
			return false, executionstore.ErrConflict
		}
		state, err := r.execution()
		if err != nil {
			return false, err
		}
		if lease.IsZero() {
			for _, batch := range c.Batches {
				for _, event := range batch.Events {
					if executionstore.Fenced(event.Type) {
						return false, executionstore.ErrLeaseLost
					}
				}
			}
		} else if lease.Key != key || r.Lease.Owner != lease.Owner || r.Lease.Epoch != lease.Epoch || r.Lease.UntilUnixMilli <= s.now().UnixMilli() {
			return false, executionstore.ErrLeaseLost
		}
		if _, err := executionstore.Fold(state.ExecutionState, &c); err != nil {
			return false, err
		}
		r.Key = key
		r.Commits = append(r.Commits, c)
		return true, nil
	})
}
func (s Executions) Acquire(ctx context.Context, key effect.AssignmentKey, owner string, ttl time.Duration) (lease executionstore.Lease, ok bool, err error) {
	if owner == "" || ttl <= 0 {
		return lease, false, fmt.Errorf("execution owner and positive lease duration required")
	}
	err = transact(ctx, s.Records, "executions", key, func(r *executionRecord, exists bool) (bool, error) {
		if !exists {
			return false, effect.ErrExecutionNotFound
		}
		state, err := r.execution()
		if err != nil {
			return false, err
		}
		if state.Terminal() {
			return false, nil
		}
		now := s.now()
		expired := r.Lease.UntilUnixMilli <= now.UnixMilli()
		if r.Lease.Owner != "" && r.Lease.Owner != owner && !expired {
			return false, nil
		}
		epoch := r.Lease.Epoch
		if r.Lease.Owner != owner || expired {
			epoch++
		}
		lease = executionstore.Lease{Key: key, Owner: owner, Epoch: epoch, UntilUnixMilli: now.Add(ttl).UnixMilli()}
		if epoch != r.Lease.Epoch {
			event, err := ledger.NewEvent(executionstore.EventExecutionClaimed, now.UnixMilli(), executionstore.Claimed{Owner: owner, Epoch: epoch})
			if err != nil {
				return false, err
			}
			c := ledger.Commit{Seq: r.head().Next, CommitID: executionstore.DeriveCommitID(key, "claim", fmt.Sprint(uint64(epoch))), Batches: []ledger.EventBatch{{Events: []ledger.Event{event}}}}
			if _, err := executionstore.Fold(state.ExecutionState, &c); err != nil {
				return false, err
			}
			r.Commits = append(r.Commits, c)
		}
		r.Lease = lease
		ok = true
		return true, nil
	})
	return
}
func (s Executions) Renew(ctx context.Context, lease executionstore.Lease, ttl time.Duration) error {
	return transact(ctx, s.Records, "executions", lease.Key, func(r *executionRecord, exists bool) (bool, error) {
		if !exists {
			return false, effect.ErrExecutionNotFound
		}
		state, err := r.execution()
		if err != nil {
			return false, err
		}
		if ttl <= 0 || lease.IsZero() || state.Terminal() || r.Lease.Owner != lease.Owner || r.Lease.Epoch != lease.Epoch || r.Lease.UntilUnixMilli <= s.now().UnixMilli() {
			return false, executionstore.ErrLeaseLost
		}
		r.Lease.UntilUnixMilli = s.now().Add(ttl).UnixMilli()
		return true, nil
	})
}
func (s Executions) LeaseOf(ctx context.Context, key effect.AssignmentKey) (lease executionstore.Lease, ok bool, err error) {
	err = transact(ctx, s.Records, "executions", key, func(r *executionRecord, exists bool) (bool, error) {
		if !exists {
			return false, effect.ErrExecutionNotFound
		}
		lease = r.Lease
		ok = lease.Owner != ""
		return false, nil
	})
	return
}
func (s Executions) ListOwned(ctx context.Context, owner string) ([]effect.AssignmentKey, error) {
	records, err := scan[executionRecord](ctx, s.Records, "executions")
	if err != nil {
		return nil, err
	}
	keys := make([]effect.AssignmentKey, 0)
	for _, r := range records {
		if r.Lease.Owner == owner {
			keys = append(keys, r.Key)
		}
	}
	slices.SortFunc(keys, func(a, b effect.AssignmentKey) int { return compareKey(a, b) })
	return keys, nil
}
func compareKey(a, b effect.AssignmentKey) int {
	// JSON encoding gives the same stable ordering across process incarnations.
	if a.Session < b.Session {
		return -1
	}
	if a.Session > b.Session {
		return 1
	}
	if a.OwnerKind < b.OwnerKind {
		return -1
	}
	if a.OwnerKind > b.OwnerKind {
		return 1
	}
	if a.OwnerID < b.OwnerID {
		return -1
	}
	if a.OwnerID > b.OwnerID {
		return 1
	}
	if a.Effect < b.Effect {
		return -1
	}
	if a.Effect > b.Effect {
		return 1
	}
	return 0
}
