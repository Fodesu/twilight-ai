package writer

import (
	"context"
	"errors"

	"github.com/felinics/twilight/agentcore/artifact"
	"github.com/felinics/twilight/agentcore/session"
)

// Delete tombstones a Session and reclaims along its path, then
// releases the retention claims of the segments and commits that reclaim
// names. A prefix another session still covers keeps the claims
// of the commits it still holds. A nil admission ledger releases nothing.
// The Session must not be open in this process; close its Writer first. A
// root already deleted is not an error.
func Delete(ctx context.Context, store session.Maintenance, admission Admission, sid session.SessionID) error {
	if store == nil {
		return errors.New("writer: nil store")
	}
	if err := releasePending(ctx, store, admission.Ledger); err != nil {
		return err
	}
	report, err := store.Delete(ctx, sid)
	if err != nil {
		if session.IsCode(err, session.ErrNotFound) {
			return releasePending(ctx, store, admission.Ledger)
		}
		return err
	}
	if err := releaseReport(ctx, admission, report); err != nil {
		return err
	}
	return releasePending(ctx, store, admission.Ledger)
}

// Collect reclaims the commit segments and suffixes no live Session reaches
//
//	and then releases the commit claims of what it reclaimed
//
// every claim owned by a removed segment, and the claims of the
// commits a truncation dropped. Storage writes a durable reclaim event before
// destructive changes. If claim release fails, the next Delete or Collect
// retries the event after verifying the commits are absent.
func Collect(ctx context.Context, store session.Maintenance, admission Admission) (session.CollectReport, error) {
	if store == nil {
		return session.CollectReport{}, errors.New("writer: nil store")
	}
	if err := releasePending(ctx, store, admission.Ledger); err != nil {
		return session.CollectReport{}, err
	}
	report, err := store.Collect(ctx)
	if err != nil {
		return report, err
	}
	if err := releaseReport(ctx, admission, report); err != nil {
		return report, err
	}
	if err := releasePending(ctx, store, admission.Ledger); err != nil {
		return report, err
	}
	return report, nil
}

// releasePending retries durable storage-to-artifact handoffs. It releases a
// claim only after the corresponding commit is absent from the segment, then
// acknowledges the event after every release succeeds.
func releasePending(ctx context.Context, store session.Maintenance, ledger artifact.RetentionLedger) error {
	if ledger == nil {
		return nil
	}
	events, err := store.PendingReclaims(ctx)
	if err != nil {
		return err
	}
	for _, event := range events {
		allAbsent := true
		for _, commitID := range event.Commits {
			exists, err := store.CommitExists(ctx, event.Segment, commitID)
			if err != nil {
				return err
			}
			if exists {
				allAbsent = false
				continue
			}
			if err := releaseOwned(ctx, ledger, string(event.Segment), []string{string(commitID)}); err != nil {
				return err
			}
		}
		if allAbsent {
			if err := store.AcknowledgeReclaim(ctx, event.ID); err != nil {
				return err
			}
		}
	}
	return nil
}

// releaseReport releases the claims of the segments and commits report names.
// A nil ledger releases nothing. The storage outbox makes a failed release
// retryable after this report has gone away.
func releaseReport(ctx context.Context, admission Admission, report session.CollectReport) error {
	if admission.Ledger == nil {
		return nil
	}
	for _, seg := range report.Removed {
		if err := releaseOwned(ctx, admission.Ledger, string(seg), nil); err != nil {
			return err
		}
	}
	for seg, ids := range report.Dropped {
		identities := make([]string, len(ids))
		for i, id := range ids {
			identities[i] = string(id)
		}
		if err := releaseOwned(ctx, admission.Ledger, string(seg), identities); err != nil {
			return err
		}
	}
	return nil
}

// releaseOwned releases every Active commit claim of one segment, or of the
// listed commits of it when identities is non-nil.
func releaseOwned(ctx context.Context, ledger artifact.RetentionLedger, segment string, identities []string) error {
	var cursor artifact.ClaimCursor
	for {
		page, err := ledger.ClaimsByOwner(ctx, artifact.ClaimOwnerQuery{Kind: ClaimOwnerKind, Authority: segment, Identities: identities}, cursor)
		if err != nil {
			return err
		}
		for i := range page.Items {
			if page.Items[i].State != artifact.ClaimActive {
				continue
			}
			if err := ledger.ReleaseActive(ctx, page.Items[i].ID); err != nil {
				return err
			}
		}
		if page.Next == nil {
			return nil
		}
		cursor = *page.Next
	}
}
