package localapp

import (
	"context"
	"errors"
	"sort"
	"strings"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/inbox"
	"github.com/felinics/twilight/agentcore/chatlog"
	"github.com/felinics/twilight/agentcore/compaction"
	"github.com/felinics/twilight/agentcore/driver"
	"github.com/felinics/twilight/agentcore/ledger"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/effect"
	"github.com/google/uuid"
)

// CompactSession records explicit maintenance, then lets the normal session
// driver execute and recover it independently of the requesting client.
func (a *App) CompactSession(ctx context.Context, req map[string]any) (map[string]any, error) {
	sid := session.SessionID(stringField(req, "sessionId"))
	if sid == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("sessionId is required"))
	}
	id := compaction.ID(stringField(req, "compactId"))
	if _, exists := req["compactId"]; exists && (strings.TrimSpace(string(id)) == "" || len(id) > 256 || strings.ContainsAny(string(id), "\r\n\x00")) {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("compactId must contain 1..256 bytes without newlines or NUL"))
	}
	if a.execution == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("configure a provider model before compacting"))
	}
	actor, err := a.activate(ctx, sid)
	if err != nil {
		return nil, err
	}
	actor.mu.Lock()
	defer actor.mu.Unlock()
	state, err := compaction.Read(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return nil, err
	}
	if previous, exists := state.Operations[id]; exists {
		return map[string]any{"compactId": string(id), "compactStatus": string(previous.Status)}, nil
	}
	queue, _, err := inbox.Read(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return nil, err
	}
	if previous, exists := queue.Receipts[(inbox.Request{ID: string(id), Kind: inbox.Compact}).Key()]; exists {
		return compactReceipt(previous)
	}
	if len(queue.Pending) > 0 {
		last := queue.Receipts[queue.Pending[len(queue.Pending)-1]]
		if last.Kind == inbox.Compact {
			return compactReceipt(last)
		}
	}
	if state.Pending != "" && len(queue.Pending) == 0 {
		return map[string]any{"compactId": string(state.Pending), "compactStatus": string(compaction.Pending)}, nil
	}
	if id == "" {
		id = compaction.ID(uuid.NewString())
	}
	if err := a.enqueue(ctx, actor, inbox.Request{ID: string(id), Kind: inbox.Compact}); err != nil {
		return nil, err
	}
	if err := a.dispatchInbox(ctx, actor); err != nil {
		return nil, err
	}
	actor.lastError = ""
	actor.busy = true
	wake(actor)
	state, err = compaction.Read(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return nil, err
	}
	if operation, exists := state.Operations[id]; exists {
		return map[string]any{"compactId": string(id), "compactStatus": string(operation.Status)}, nil
	}
	queue, _, err = inbox.Read(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return nil, err
	}
	return compactReceipt(queue.Receipts[(inbox.Request{ID: string(id), Kind: inbox.Compact}).Key()])
}

func compactReceipt(item inbox.Item) (map[string]any, error) {
	if item.Status == inbox.Failed {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New(item.Error))
	}
	return map[string]any{"compactId": item.ID, "compactStatus": string(item.Status)}, nil
}

// A durable cancellation disposition precedes physical cancellation. Recovery
// repeats cleanup until the executor is terminal and the driver can ACK it.
func (a *App) reconcileCancelledCompactions(ctx context.Context, actor *activation) (bool, error) {
	state, err := compaction.Read(ctx, actor.writer.Projections(), actor.writer.SessionID())
	if err != nil {
		return false, err
	}
	waiting := false
	for _, operation := range state.Operations {
		if operation.Status != compaction.Failed || operation.Code != "cancelled" || operation.Acknowledged {
			continue
		}
		key := operation.Request.Key(actor.writer.SessionID())
		attachment, err := a.worker.Abort(ctx, key)
		if err != nil {
			return false, err
		}
		if attachment.State == effect.AttachmentAborted || attachment.State == effect.AttachmentTerminal {
			continue
		}
		if err := a.worker.Cancel(ctx, key); err != nil {
			return false, err
		}
		if attachment.State == effect.AttachmentOrphaned {
			if err := a.worker.RecoverExecution(ctx, key); err != nil {
				return false, err
			}
		}
		waiting = true
	}
	return waiting, nil
}

func (a *App) startCompaction(ctx context.Context, actor *activation, id compaction.ID) error {
	sid := actor.writer.SessionID()
	state, err := compaction.Read(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return err
	}
	// A crash after Start and before inbox settlement reuses the durable operation.
	if _, exists := state.Operations[id]; exists {
		return nil
	}
	current, err := chatlog.ReadContext(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return err
	}
	// Explicit compaction summarizes the settled context, including short sessions.
	// The planner still preserves any suffix required for tool-call closure.
	plan, possible, err := chatlog.PlanCompaction(current.Entries, 0)
	if err != nil {
		return err
	}
	if !possible {
		return connect.NewError(connect.CodeFailedPrecondition, errors.New("no conversation context to compact"))
	}
	entries, err := chatlog.NewMaterializer(a.kernel.Content).Entries(ctx, current.Entries)
	if err != nil {
		return err
	}
	selection, err := a.settings.Get(ctx, sid)
	if err != nil {
		return err
	}
	ref, err := a.presetFor(selection)
	if err != nil {
		return err
	}
	preset, err := a.execution.Presets.Resolve(ref)
	if err != nil {
		return err
	}
	request, err := (contextPolicy{model: preset.Model}).BuildSummary(ctx, &driver.CompactionContext{SessionID: sid, Plan: plan, Entries: entries})
	if err != nil {
		return err
	}
	if err := a.execution.Compactions.Start(ctx, actor.writer, id, plan, &request); err != nil {
		if errors.Is(err, turn.ErrConflict) || errors.Is(err, chatlog.ErrContextChanged) || errors.Is(err, compaction.ErrPending) {
			return connect.NewError(connect.CodeFailedPrecondition, err)
		}
		return err
	}
	actor.lastError = ""
	actor.busy = true
	wake(actor)
	return nil
}

// Completed operations travel with their paginated summary entry. Pending and
// unsuccessful operations remain visible even when no summary was committed.
type compactActivity struct {
	ID       compaction.ID     `json:"id"`
	Status   compaction.Status `json:"status"`
	Text     string            `json:"text,omitempty"`
	position ledger.Position
}

func compactionActivities(state compaction.State, surface chatlog.Surface) (map[chatlog.SummaryID]compaction.ID, []compactActivity) {
	summaries := make(map[chatlog.SummaryID]compaction.ID)
	activities := make([]compactActivity, 0)
	for id, operation := range state.Operations {
		if operation.Status == compaction.Applied {
			if view, ok := surface.Compactions.Get(operation.CompactionID); ok {
				summaries[view.Compaction.SummaryID] = id
			}
			continue
		}
		activities = append(activities, compactActivity{
			ID: id, Status: operation.Status, Text: operation.Message,
			position: operation.Request.Plan.CoveredThrough,
		})
	}
	sort.Slice(activities, func(i, j int) bool {
		if activities[i].position != activities[j].position {
			return activities[i].position.Less(activities[j].position)
		}
		return activities[i].ID < activities[j].ID
	})
	return summaries, activities
}
