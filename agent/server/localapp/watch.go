package localapp

import (
	"context"
	"encoding/json"
	"time"

	"github.com/felinics/twilight/agentcore/ledger"
	coreruntime "github.com/felinics/twilight/agentcore/runtime"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/effect"
)

// WatchSession streams recoverable durable pages and provisional progress.
// Reconnect with an entry offset. Provisional text is replaced by committed
// assistant entries, so a dropped progress frame cannot corrupt history.
func (a *App) WatchSession(ctx context.Context, req map[string]any, send func(map[string]any) error) error {
	sid := session.SessionID(stringField(req, "sessionId"))
	if _, err := a.store.Record(ctx, sid); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	offset := intField(req, "offset", 0)
	frames := make(chan effect.ProgressFrame, 128)
	steps := make(map[effect.AssignmentKey]turn.StepID)
	refresh := make(chan struct{}, 1)
	subscribed := make(map[effect.AssignmentKey]context.CancelFunc)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	var previous string
	var revision ledger.CommitSeq
	var previousActorError string
	var sessionVersion uint64
	lastShellRefresh := time.Now()
	actorError := func() string {
		a.mu.Lock()
		actor := a.active[sid]
		a.mu.Unlock()
		if actor == nil {
			return ""
		}
		actor.mu.Lock()
		defer actor.mu.Unlock()
		return actor.lastError
	}
	publish := func() error {
		sessionVersion = a.sessionVersion.Load()
		lastShellRefresh = time.Now()
		previousActorError = actorError()
		snapshot, err := a.GetTranscript(ctx, map[string]any{"sessionId": string(sid), "offset": float64(offset), "limit": float64(200), "includePending": req["includePending"], "includeTurnCompletions": req["includeTurnCompletions"]})
		if err != nil {
			return err
		}
		raw, _ := json.Marshal(snapshot)
		if string(raw) != previous {
			snapshot["type"] = "snapshot"
			if err = send(snapshot); err != nil {
				return err
			}
			previous = string(raw)
		}
		offset = int(snapshot["nextOffset"].(float64))
		revision = ledger.CommitSeq(snapshot["revision"].(float64))
		if more, _ := snapshot["hasMore"].(bool); more {
			select {
			case refresh <- struct{}{}:
			default:
			}
			return nil
		}
		if a.worker != nil {
			work, e := coreruntime.Inspect(ctx, a.kernel.Projections, sid)
			if e != nil {
				return e
			}
			active := make(map[effect.AssignmentKey]bool, len(work.Executions))
			for _, key := range work.Executions {
				active[key] = true
			}
			for key, stop := range subscribed {
				if !active[key] {
					stop()
					delete(subscribed, key)
					delete(steps, key)
				}
			}
			for _, key := range work.Executions {
				if subscribed[key] != nil {
					continue
				}
				progressCtx, stop := context.WithCancel(ctx)
				subscribed[key] = stop
				go func(key effect.AssignmentKey) {
					_ = a.worker.Progress(progressCtx, key, 0, func(frame effect.ProgressFrame) bool {
						select {
						case frames <- frame:
							return true
						case <-progressCtx.Done():
							return false
						}
					})
				}(key)
			}
		}
		return nil
	}
	if err := publish(); err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-a.ctx.Done():
			return a.ctx.Err()
		case frame := <-frames:
			// A committed assistant entry is identified by its model StepID.
			stepID, known := steps[frame.Key]
			if !known {
				execution, _, found, err := a.executions.Load(ctx, frame.Key)
				if err != nil {
					return err
				}
				if !found {
					continue
				}
				stepID = execution.Assignment.StepID
				if subscribed[frame.Key] != nil {
					steps[frame.Key] = stepID
				}
			}
			payload := any(nil)
			if len(frame.Payload) > 0 {
				_ = json.Unmarshal(frame.Payload, &payload)
			}
			if err := send(map[string]any{
				"type":       "progress",
				"effect":     string(frame.Key.Effect),
				"stepId":     string(stepID),
				"ownerKind":  string(frame.Key.OwnerKind),
				"kind":       string(frame.Kind),
				"sequence":   frame.Sequence,
				"generation": frame.Generation,
				"payload":    payload,
			}); err != nil {
				return err
			}
		case <-ticker.C:
			// An unchanged durable head needs no projection fold or history
			// materialization. Provisional progress has its own channel.
			page, err := a.store.ReadCommits(ctx, session.CommitReadRequest{SessionID: sid, From: revision, Limit: 1})
			if err != nil {
				return err
			}
			shellRefresh := a.tools != nil && a.tools.hasRunningBackgroundShell(string(sid)) && time.Since(lastShellRefresh) >= time.Second
			if page.Head.Next == revision && actorError() == previousActorError && sessionVersion == a.sessionVersion.Load() && !shellRefresh {
				continue
			}
			if err := publish(); err != nil {
				return err
			}
		case <-refresh:
			if err := publish(); err != nil {
				return err
			}
		}
	}
}
