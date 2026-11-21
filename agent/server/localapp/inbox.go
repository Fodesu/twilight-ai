package localapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"
	"unicode"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/inbox"
	"github.com/felinics/twilight/agentcore/chatlog"
	"github.com/felinics/twilight/agentcore/compaction"
	"github.com/felinics/twilight/agentcore/jsonstable"
	"github.com/felinics/twilight/agentcore/ledger"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/session/unit"
	"github.com/felinics/twilight/agentcore/session/writer"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/sessionstore"
	"github.com/google/uuid"
)

func commitInbox(ctx context.Context, actor *activation, parts ...unit.Part) error {
	result, err := unit.Commit(ctx, actor.writer, time.Now().UnixMilli(), unit.Work{
		CommitID: ledger.CommitID("agent/inbox/" + uuid.NewString()), Parts: parts,
	})
	if err != nil {
		return err
	}
	if result.Outcome != writer.CommitApplied && result.Outcome != writer.CommitAlreadyApplied {
		return fmt.Errorf("inbox: %s: %s", result.Outcome, result.Detail)
	}
	return nil
}

func (a *App) enqueue(ctx context.Context, actor *activation, request inbox.Request) error {
	state, _, err := inbox.Read(ctx, actor.writer.Projections(), actor.writer.SessionID())
	if err != nil {
		return err
	}
	if previous, exists := state.Receipts[request.Key()]; exists {
		if previous.Request != request {
			return connect.NewError(connect.CodeAlreadyExists, errors.New("request ID was reused with different content"))
		}
		return nil
	}
	// Inputs admitted before the inbox module also own their request identity.
	if request.Kind == inbox.Message {
		chat, err := chatlog.ReadSurface(ctx, actor.writer.Projections(), actor.writer.SessionID())
		if err != nil {
			return err
		}
		if previous, exists := chat.Inputs.Get(chatlog.InputID(request.ID)); exists {
			var body struct {
				Text string `json:"text"`
			}
			if err := previous.Input.Content.Decode(&body); err != nil {
				return err
			}
			if body.Text != request.Text || previous.Input.Placement.Effective() != request.Placement {
				return connect.NewError(connect.CodeAlreadyExists, errors.New("input ID was reused with different content"))
			}
			return nil
		}
	}
	return commitInbox(ctx, actor, inbox.Submit(request))
}

func (a *App) completeBackgroundShell(completion backgroundShellCompletion) {
	if completion.Session == "" {
		slog.Error("background shell completed without a session", "shell_id", completion.ID)
		return
	}
	text := fmt.Sprintf("Background shell completed.\nShell ID: %s\nCommand: %s\nExit code: %d", completion.ID, completion.Command, completion.ExitCode)
	if strings.TrimSpace(completion.Output) != "" {
		text += "\nOutput:\n" + completion.Output
	}
	request := inbox.Request{
		ID:        "background-shell-" + completion.ID,
		Kind:      inbox.Message,
		Text:      text,
		Placement: chatlog.PlacementNextTurn,
	}
	delay := 100 * time.Millisecond
	for {
		actor, err := a.activate(a.ctx, session.SessionID(completion.Session))
		if err == nil {
			actor.mu.Lock()
			err = a.enqueue(a.ctx, actor, request)
			if err == nil && a.execution != nil {
				err = a.dispatchInbox(a.ctx, actor)
			}
			if err == nil {
				actor.busy = actor.runtime != nil
				wake(actor)
			}
			actor.mu.Unlock()
		}
		if err == nil || a.ctx.Err() != nil {
			return
		}
		slog.Debug("retry background shell completion delivery", "shell_id", completion.ID, "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-a.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		delay = min(delay*2, 5*time.Second)
	}
}

// dispatchInbox runs under the activation lock before each finite runtime step.
// A compact request is a barrier between adjacent batches of next-turn inputs.
func (a *App) dispatchInbox(ctx context.Context, actor *activation) error {
	sid := actor.writer.SessionID()
	queue, _, err := inbox.Read(ctx, actor.writer.Projections(), sid)
	if err != nil || len(queue.Pending) == 0 {
		return err
	}
	maintenance, err := compaction.Read(ctx, actor.writer.Projections(), sid)
	if err != nil || maintenance.Pending != "" {
		return err
	}
	turns, err := sessionstore.ReadSurface(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return err
	}
	_, active := turns.Active()
	chat, err := chatlog.ReadSurface(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return err
	}
	items := queue.Items()
	if active {
		// Steering is explicitly addressed to the active turn and bypasses
		// next-turn inputs waiting behind the current work.
		for _, item := range items {
			if item.Kind == inbox.Message && item.Placement == chatlog.PlacementTurn {
				if err = dispatchMessage(ctx, actor, item); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if len(chat.SubmittedInputs()) > 0 {
		return nil
	}
	for _, item := range items {
		if item.Kind == inbox.Compact {
			if item.Key() != items[0].Key() {
				break
			}
			err = a.startCompaction(ctx, actor, compaction.ID(item.ID))
			if err != nil {
				var rpcError *connect.Error
				if !errors.As(err, &rpcError) {
					return err
				}
				return commitInbox(ctx, actor, inbox.Settle(item.Key(), inbox.Failed, rpcError.Message()))
			}
			return commitInbox(ctx, actor, inbox.Settle(item.Key(), inbox.Dispatched, ""))
		}
		if err = dispatchMessage(ctx, actor, item); err != nil {
			return err
		}
	}
	return nil
}

func dispatchMessage(ctx context.Context, actor *activation, item inbox.Item) error {
	content, err := jsonstable.FromValue(map[string]any{"text": item.Text})
	if err != nil {
		return err
	}
	return commitInbox(ctx, actor,
		chatlog.SubmitInputWithPlacement(turn.InputID(item.ID), content, item.Placement),
		inbox.Settle(item.Key(), inbox.Dispatched, ""))
}

type inboxSnapshot struct {
	Items []inbox.Item `json:"items"`
	Total int          `json:"total"`
}

// Preview bounds keep large queued prompts out of every streaming frame.
func inboxItems(queue inbox.State, chat chatlog.Surface) inboxSnapshot {
	items := queue.Items()
	for _, input := range chat.SubmittedInputs() {
		view, _ := chat.Inputs.Get(input.ID)
		var body struct {
			Text string `json:"text"`
		}
		_ = input.Content.Decode(&body)
		items = append(items, inbox.Item{Request: inbox.Request{
			ID: string(input.ID), Kind: inbox.Message, Text: body.Text, Placement: input.Placement,
		}, Status: inbox.Queued, Position: view.Position})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Position.Less(items[j].Position) })
	total := len(items)
	items = items[:min(total, 64)]
	for i := range items {
		var preview strings.Builder
		n := 0
		for _, ch := range items[i].Text {
			if n == 160 {
				preview.WriteRune('…')
				break
			}
			if unicode.IsControl(ch) {
				ch = ' '
			}
			preview.WriteRune(ch)
			n++
		}
		items[i].Text = preview.String()
	}
	return inboxSnapshot{Items: items, Total: total}
}
