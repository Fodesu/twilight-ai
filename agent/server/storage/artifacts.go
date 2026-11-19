package storage

import (
	"context"
	"slices"
	"sort"

	"github.com/felinics/twilight/agentcore/artifact"
)

type Artifacts struct{ Records }

func (s Artifacts) CreateBinding(ctx context.Context, b artifact.Binding) (artifact.Binding, error) {
	want, err := artifact.NewBinding(b.ID, b.Ref)
	if err != nil {
		return artifact.Binding{}, err
	}
	if b.Digest != want.Digest {
		return artifact.Binding{}, artifactError(artifact.ErrInvalid, "binding digest mismatch")
	}
	err = transact(ctx, s.Records, "bindings", b.ID, func(old *artifact.Binding, exists bool) (bool, error) {
		if exists {
			if old.Digest != b.Digest {
				return false, artifactError(artifact.ErrConflict, "binding already exists")
			}
			return false, nil
		}
		*old = b
		return true, nil
	})
	return b, err
}

func (s Artifacts) LookupBinding(ctx context.Context, id artifact.BindingID) (b artifact.Binding, ok bool, err error) {
	err = transact(ctx, s.Records, "bindings", id, func(v *artifact.Binding, exists bool) (bool, error) { b, ok = *v, exists; return false, nil })
	return
}

func (s Artifacts) ResolveBinding(ctx context.Context, id artifact.BindingID) (artifact.Binding, error) {
	b, ok, err := s.LookupBinding(ctx, id)
	if err == nil && !ok {
		err = artifactError(artifact.ErrNotFound, string(id))
	}
	return b, err
}

func (s Artifacts) Activate(ctx context.Context, id artifact.ClaimID, owner artifact.ClaimOwner, set artifact.BindingSet) (artifact.RetentionClaim, error) {
	if id == "" || owner.Kind == "" || owner.Identity == "" || len(set.BindingIDs) == 0 {
		return artifact.RetentionClaim{}, artifactError(artifact.ErrInvalid, "empty claim")
	}
	rebuilt, err := (artifact.SetBuilder{Resolver: s}).Build(ctx, set.BindingIDs)
	if err != nil {
		return artifact.RetentionClaim{}, err
	}
	if rebuilt.RefSetDigest != set.RefSetDigest || !slices.Equal(rebuilt.BindingIDs, set.BindingIDs) {
		return artifact.RetentionClaim{}, artifactError(artifact.ErrInvalid, "binding set mismatch")
	}
	claim := artifact.RetentionClaim{ID: id, Owner: owner, BindingSet: set, State: artifact.ClaimActive}
	err = transact(ctx, s.Records, "claims", id, func(old *artifact.RetentionClaim, exists bool) (bool, error) {
		if exists {
			if old.State != artifact.ClaimActive || old.Owner != owner || old.BindingSet.RefSetDigest != set.RefSetDigest || !slices.Equal(old.BindingSet.BindingIDs, set.BindingIDs) {
				return false, artifactError(artifact.ErrConflict, "claim already exists")
			}
			return false, nil
		}
		*old = claim
		return true, nil
	})
	return claim, err
}

func (s Artifacts) LookupClaim(ctx context.Context, id artifact.ClaimID) (c artifact.RetentionClaim, ok bool, err error) {
	err = transact(ctx, s.Records, "claims", id, func(v *artifact.RetentionClaim, exists bool) (bool, error) { c, ok = *v, exists; return false, nil })
	return
}

func (s Artifacts) ReleaseActive(ctx context.Context, id artifact.ClaimID) error {
	return transact(ctx, s.Records, "claims", id, func(v *artifact.RetentionClaim, exists bool) (bool, error) {
		if !exists {
			return false, artifactError(artifact.ErrNotFound, string(id))
		}
		if v.State == artifact.ClaimReleased {
			return false, nil
		}
		v.State = artifact.ClaimReleased
		return true, nil
	})
}

func (s Artifacts) ClaimsByOwner(ctx context.Context, q artifact.ClaimOwnerQuery, cursor artifact.ClaimCursor) (artifact.ClaimPage, error) {
	if q.Kind == "" || q.Authority == "" {
		return artifact.ClaimPage{}, artifactError(artifact.ErrInvalid, "owner scope required")
	}
	items, err := scan[artifact.RetentionClaim](ctx, s.Records, "claims")
	if err != nil {
		return artifact.ClaimPage{}, err
	}
	items = slices.DeleteFunc(items, func(c artifact.RetentionClaim) bool {
		return c.Owner.Kind != q.Kind || c.Owner.Authority != q.Authority || c.Owner.Identity == "" || (q.Identities != nil && !slices.Contains(q.Identities, c.Owner.Identity))
	})
	sort.Slice(items, func(i, j int) bool { return items[i].ID < items[j].ID })
	if cursor.Watermark == "" && len(items) > 0 {
		cursor.Watermark = items[len(items)-1].ID
	}
	items = slices.DeleteFunc(items, func(c artifact.RetentionClaim) bool { return c.ID <= cursor.After || c.ID > cursor.Watermark })
	limit := q.Limit
	if limit <= 0 {
		limit = artifact.DefaultClaimPageSize
	}
	page := artifact.ClaimPage{Items: items}
	if len(items) > limit {
		page.Items = items[:limit]
		page.Next = &artifact.ClaimCursor{Watermark: cursor.Watermark, After: items[limit-1].ID}
	}
	return page, nil
}

func artifactError(code artifact.ErrorCode, detail string) error {
	return &artifact.Error{Code: code, Operation: "local_storage", Detail: detail}
}
