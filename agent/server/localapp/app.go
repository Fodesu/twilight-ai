// Package localapp composes the local application boundary over Agent Core.
package localapp

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/agent/server/inbox"
	"github.com/felinics/twilight/agent/server/storage"
	"github.com/felinics/twilight/agentcore/chatlog"
	"github.com/felinics/twilight/agentcore/compaction"
	"github.com/felinics/twilight/agentcore/executor"
	"github.com/felinics/twilight/agentcore/module"
	"github.com/felinics/twilight/agentcore/preset"
	coreruntime "github.com/felinics/twilight/agentcore/runtime"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/session/filestore"
	"github.com/felinics/twilight/agentcore/session/unit"
	"github.com/felinics/twilight/agentcore/sessionkernel"
	"github.com/felinics/twilight/agentcore/testutil/local"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/sessionstore"
	"github.com/felinics/twilight/sdk"
	"github.com/google/uuid"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	defaultPageSize     = 50
	transcriptByteLimit = 4 * 1024 * 1024
)

type transcriptIndex struct {
	mu                     sync.Mutex
	revision               uint64
	valid                  bool
	includePending         bool
	includeTurnCompletions bool
	ordered                []chatlog.SurfaceEntry
}

// App owns the process-local composition of durable Session state and the
// module registry. Session writes remain fenced by Agent Core's lease handle.
type App struct {
	indexes        sync.Map
	store          *filestore.Store
	kernel         *sessionkernel.Kernel
	started        time.Time
	ctx            context.Context
	cancel         context.CancelFunc
	mu             sync.Mutex
	active         map[session.SessionID]*activation
	wg             sync.WaitGroup
	closeOnce      sync.Once
	closeErr       error
	executions     storage.Executions
	owner          string
	tools          *workspaceTools
	worker         *executor.Worker
	backend        *local.LocalExecutor
	progress       *executor.ProgressHub
	execution      *coreruntime.Execution
	preset         preset.PresetRef
	settings       storage.Settings
	titles         storage.Titles
	workspace      string
	models         modelDiscovery
	providerModel  *sdk.Model
	defaultModel   string
	baseModel      turn.ModelRef
	providerName   string
	mcpSessions    []*mcp.ClientSession
	sessionVersion atomic.Uint64
}

func Open(dataDir string) (*App, error) { return OpenWithOptions(dataDir, Options{}) }
func OpenWithOptions(dataDir string, options Options) (*App, error) {
	store, err := filestore.New(dataDir)
	if err != nil {
		return nil, err
	}
	content, err := filestore.NewContentStore(dataDir, sessionstore.FrozenAuthority, filestore.ContentStoreOptions{})
	if err != nil {
		return nil, err
	}
	artifacts := storage.Artifacts{Records: storage.Records{Root: filepath.Join(dataDir, "records")}}
	kernel, err := sessionkernel.New(sessionkernel.Ports{
		Store: store, Content: content,
		Artifacts: sessionkernel.Artifacts{Bindings: artifacts, Ledger: artifacts},
		Modules:   []module.ModuleDescriptor{activityModule, inbox.Module},
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	app := &App{store: store, kernel: kernel, started: time.Now(), ctx: ctx, cancel: cancel, active: make(map[session.SessionID]*activation), owner: ownerID()}
	if err = app.configure(dataDir, options); err != nil {
		app.Close()
		return nil, err
	}
	app.resume()
	return app, nil
}

func (a *App) GetStatus(context.Context, map[string]any) (map[string]any, error) {
	return map[string]any{"status": "ready", "version": "0.1.0", "uptimeSeconds": time.Since(a.started).Seconds(), "providerConfigured": a.execution != nil, "workspace": a.workspace}, nil
}

func (a *App) CreateSession(ctx context.Context, _ map[string]any) (map[string]any, error) {
	id := session.SessionID(uuid.NewString())
	_, err := a.store.Create(ctx, session.CreateRequest{SessionID: id, CreatedAtUnixMilli: time.Now().UnixMilli()})
	if err != nil {
		return nil, err
	}
	return map[string]any{"sessionId": string(id)}, nil
}

func (a *App) ListSessions(ctx context.Context, req map[string]any) (map[string]any, error) {
	after := session.SessionID(stringField(req, "after"))
	limit := intField(req, "limit", defaultPageSize)
	if limit < 1 || limit > 200 {
		return nil, errors.New("limit must be between 1 and 200")
	}
	page, err := a.store.ListSessions(ctx, after, limit)
	if err != nil {
		return nil, err
	}
	items := make([]any, 0, len(page.Items))
	for _, record := range page.Items {
		title, err := a.titles.Get(ctx, record.ID)
		if err != nil {
			return nil, err
		}
		items = append(items, map[string]any{"sessionId": string(record.ID), "createdAtUnixMilli": record.CreatedAtUnixMilli, "title": title.Title})
	}
	return map[string]any{"sessions": items, "next": string(page.Next), "hasMore": page.More}, nil
}

func (a *App) SendMessage(ctx context.Context, req map[string]any) (map[string]any, error) {
	sid := session.SessionID(stringField(req, "sessionId"))
	message := stringField(req, "text")
	if sid == "" || message == "" {
		return nil, errors.New("sessionId and non-empty text are required")
	}
	if len(message) > 256*1024 {
		return nil, errors.New("message exceeds 256 KiB")
	}
	actor, err := a.activate(ctx, sid)
	if err != nil {
		return nil, err
	}
	actor.mu.Lock()
	defer actor.mu.Unlock()
	inputID := stringField(req, "inputId")
	if inputID == "" {
		inputID = uuid.NewString()
	}
	placement := chatlog.PlacementTurn
	switch stringField(req, "placement") {
	case "", "steer", "turn":
	case "next", "next_turn":
		placement = chatlog.PlacementNextTurn
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("placement must be steer or next"))
	}
	request := inbox.Request{ID: inputID, Kind: inbox.Message, Text: message, Placement: placement}
	if err = a.enqueue(ctx, actor, request); err != nil {
		return nil, err
	}
	if a.execution != nil {
		if err = a.dispatchInbox(ctx, actor); err != nil {
			return nil, err
		}
	}
	actor.busy = a.execution != nil
	wake(actor)
	return map[string]any{"inputId": inputID, "status": "queued"}, nil
}

func (a *App) GetTranscript(ctx context.Context, req map[string]any) (map[string]any, error) {
	sid := session.SessionID(stringField(req, "sessionId"))
	if sid == "" {
		return nil, errors.New("sessionId is required")
	}
	if _, err := a.store.Record(ctx, sid); err != nil {
		return nil, err
	}
	reader := a.kernel.Projections
	// Inspect first. A newer chat head remains running until all projections
	// agree, so terminal snapshots always include the committed final answer.
	work, err := coreruntime.Inspect(ctx, reader, sid)
	if err != nil {
		return nil, err
	}
	value, head, err := reader.Load(ctx, sid, chatlog.SurfaceProjectionID, chatlog.SurfaceProjection.Version)
	if err != nil {
		return nil, err
	}
	surface := value.(chatlog.Surface)
	includeTurnCompletions := req["includeTurnCompletions"] == true
	historyValue, historyHead, err := reader.Load(ctx, sid, turnHistoryProjection.ID, turnHistoryProjection.Version)
	if err != nil {
		return nil, err
	}
	history := historyValue.(turnHistory)
	activity, activityHead, err := reader.Load(ctx, sid, activityProjection.ID, activityProjection.Version)
	if err != nil {
		return nil, err
	}
	maintenanceValue, maintenanceHead, err := reader.Load(ctx, sid, compaction.ProjectionID, compaction.Projection.Version)
	if err != nil {
		return nil, err
	}
	maintenance := maintenanceValue.(compaction.State)
	queue, queueHead, err := inbox.Read(ctx, reader, sid)
	if err != nil {
		return nil, err
	}
	summaryOperations, compactions := compactionActivities(maintenance, surface)
	if maintenance.Pending != "" {
		current := activity.(turnActivity)
		current.Phase = "compacting"
		activity = current
	}
	indexValue, _ := a.indexes.LoadOrStore(sid, &transcriptIndex{})
	index := indexValue.(*transcriptIndex)
	index.mu.Lock()
	includePending := req["includePending"] != false
	if !index.valid || index.revision != uint64(head.Next) || index.includePending != includePending || index.includeTurnCompletions != includeTurnCompletions || historyHead.Next != head.Next {
		ordered := append([]chatlog.SurfaceEntry(nil), surface.EntryOrder...)
		for id, failure := range history.Failures {
			if failure.Position.Commit < head.Next {
				ordered = append(ordered, chatlog.SurfaceEntry{Kind: entryTurnFailed, ID: string(id), Position: failure.Position})
			}
		}
		if includeTurnCompletions {
			for id, completion := range history.Completed {
				// New commits can arrive between the two projection reads.
				if completion.Position.Commit < head.Next {
					ordered = append(ordered, chatlog.SurfaceEntry{Kind: entryTurnCompleted, ID: string(id), Position: completion.Position})
				}
			}
		}
		seen := make(map[chatlog.InputID]bool)
		for i, ref := range ordered {
			if ref.Kind == chatlog.EntryInput {
				id := chatlog.InputID(ref.ID)
				seen[id] = true
				if input, ok := surface.Inputs.Get(id); ok {
					ordered[i].Position = input.Position
				}
			}
		}
		surface.Inputs.Range(func(id chatlog.InputID, input chatlog.InputView) bool {
			if includePending && !seen[id] {
				ordered = append(ordered, chatlog.SurfaceEntry{Kind: chatlog.EntryInput, ID: string(id), Position: input.Position})
			}
			return true
		})
		if includePending {
			for _, item := range queue.Items() {
				if item.Kind == inbox.Message && !surface.Inputs.Has(chatlog.InputID(item.ID)) {
					ordered = append(ordered, chatlog.SurfaceEntry{Kind: chatlog.EntryInput, ID: item.ID, Position: item.Position})
				}
			}
		}
		sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Position.Less(ordered[j].Position) })
		index.ordered = ordered
		index.revision = uint64(head.Next)
		index.valid = historyHead.Next == head.Next
		index.includePending = includePending
		index.includeTurnCompletions = includeTurnCompletions
	}
	ordered := index.ordered
	index.mu.Unlock()
	offset := intField(req, "offset", 0)
	if offset < 0 {
		offset = 0
	}
	offset = min(offset, len(ordered))
	limit := intField(req, "limit", 200)
	if limit < 1 || limit > 1000 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("limit must be 1..1000"))
	}
	end := min(offset+limit, len(ordered))
	entries := make([]any, 0, end-offset)
	queued := inboxItems(queue, surface)
	queueJSON, err := json.Marshal(queued)
	if err != nil {
		return nil, err
	}
	pageBytes := len(queueJSON)
	materializer := chatlog.NewMaterializer(a.kernel.Content)
	for i, ref := range ordered[offset:end] {
		entry := map[string]any{"kind": string(ref.Kind), "id": ref.ID,
			"commit": uint64(ref.Position.Commit), "index": ref.Position.Index}
		if ref.Kind == chatlog.EntryInput {
			if item, ok := queue.Receipts["message/"+ref.ID]; ok {
				entry["text"] = item.Text
				entry["status"] = "submitted"
			}
			if input, ok := surface.Inputs.Get(chatlog.InputID(ref.ID)); ok {
				var body map[string]any
				if err := input.Input.Content.Decode(&body); err == nil {
					entry["text"] = body["text"]
				}
				entry["status"] = string(input.Status)
			}
		}
		switch ref.Kind {
		case entryTurnFailed:
			if failure, ok := history.Failures[turn.TurnID(ref.ID)]; ok {
				entry["text"] = failure.Message
				entry["status"] = "failed"
			}
		case entryTurnCompleted:
			entry["activity"] = history.Completed[turn.TurnID(ref.ID)].Activity
		case chatlog.EntryAssistant:
			value, ok := surface.Assistants.Get(chatlog.AssistantID(ref.ID))
			if !ok {
				continue
			}
			body, e := materializer.Entry(ctx, &chatlog.Entry{Kind: ref.Kind, ID: ref.ID, Assistant: &value})
			if e != nil {
				return nil, e
			}
			entry["text"] = body.Text()
			calls := make([]map[string]any, 0, len(body.Calls))
			for _, call := range body.Calls {
				calls = append(calls, map[string]any{
					"callId":         call.CallID,
					"providerCallId": call.ProviderCallID,
					"name":           call.Name,
					"input":          call.Input,
				})
			}
			entry["calls"] = calls
			entry["usage"] = body.Result.Usage
		case chatlog.EntryToolResult:
			value, ok := surface.ToolResults.Get(chatlog.ToolResultID(ref.ID))
			if !ok {
				continue
			}
			body, e := materializer.Entry(ctx, &chatlog.Entry{Kind: ref.Kind, ID: ref.ID, ToolResult: &value})
			if e != nil {
				return nil, e
			}
			entry["text"] = body.Text()
			entry["status"] = string(value.Status)
			entry["callId"] = string(value.CallID)
		case chatlog.EntrySummary:
			value, ok := surface.Summaries.Get(chatlog.SummaryID(ref.ID))
			if ok {
				entry["text"] = chatlog.PartsText(value.Parts)
			}
			if operation, ok := summaryOperations[chatlog.SummaryID(ref.ID)]; ok {
				entry["compactId"] = string(operation)
			}
		}
		raw, err := json.Marshal(entry)
		if err != nil {
			return nil, err
		}
		if len(raw) > transcriptByteLimit {
			return nil, connect.NewError(connect.CodeResourceExhausted, errors.New("transcript entry exceeds 4 MiB"))
		}
		if pageBytes+len(raw) > transcriptByteLimit {
			end = offset + i
			break
		}
		pageBytes += len(raw)
		entries = append(entries, entry)
	}
	status := "idle"
	if work.Ready || work.Pending || (a.execution != nil && len(queue.Pending) > 0) || work.Revision != uint64(head.Next) || activityHead.Next != head.Next || maintenanceHead.Next != head.Next || queueHead.Next != head.Next || historyHead.Next != head.Next {
		status = "running"
	}
	if len(work.Responses) > 0 {
		status = "approval"
	}
	a.mu.Lock()
	actor := a.active[sid]
	a.mu.Unlock()
	lastError := ""
	if actor != nil {
		actor.mu.Lock()
		lastError = actor.lastError
		actor.mu.Unlock()
	}
	if lastError == "" && status == "idle" {
		lastError = queue.Error
	}
	errorInHistory := false
	if status == "idle" || lastError != "" {
		turns, e := sessionstore.ReadSurface(ctx, a.kernel.Projections, sid)
		if e != nil {
			return nil, e
		}
		if len(turns.Order) > 0 {
			last := turns.Turns[turns.Order[len(turns.Order)-1]]
			if failure, ok := last.Ended().(turn.TurnFailedEnd); ok {
				if lastError == "" {
					lastError = failure.Failure.Message
				}
				errorInHistory = lastError == failure.Failure.Message && failure.Failure.Message != ""
			}
		}
	}
	if lastError != "" {
		status = "error"
	}
	// Normalize typed core values to transport JSON values.
	settings, err := a.GetSessionSettings(ctx, map[string]any{"sessionId": string(sid)})
	if err != nil {
		return nil, err
	}
	title, err := a.titles.Get(ctx, sid)
	if err != nil {
		return nil, err
	}
	var backgroundShells []map[string]any
	if a.tools != nil {
		backgroundShells = a.tools.backgroundSnapshot(string(sid))
	}
	out := map[string]any{"sessionId": string(sid), "entries": entries, "nextOffset": end, "hasMore": end < len(ordered), "status": status, "responses": work.Responses, "error": lastError, "errorInHistory": errorInHistory, "revision": work.Revision, "settings": settings, "title": title.Title, "titleRevision": title.Revision, "activity": activity, "compactions": compactions, "inbox": queued, "backgroundShells": backgroundShells}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	var normalized map[string]any
	err = json.Unmarshal(raw, &normalized)
	return normalized, err
}

func (a *App) Methods() connectrpc.Methods {
	return connectrpc.Methods{GetStatus: a.GetStatus, ListSessions: a.ListSessions, CreateSession: a.CreateSession,
		GetTranscript: a.GetTranscript, SendMessage: a.SendMessage, CompactSession: a.CompactSession, CancelTurn: a.CancelTurn, RespondToTool: a.RespondToTool, WatchSession: a.WatchSession,
		ListModels: a.ListModels, GetSessionSettings: a.GetSessionSettings, SetSessionSettings: a.SetSessionSettings,
		SetSessionTitle: a.SetSessionTitle, GenerateSessionTitle: a.GenerateSessionTitle}
}

func stringField(values map[string]any, name string) string {
	value, _ := values[name].(string)
	return value
}

func intField(values map[string]any, name string, fallback int) int {
	value, ok := values[name].(float64)
	if !ok || value != float64(int(value)) {
		return fallback
	}
	return int(value)
}

// turnInputID keeps transport identity conversion at this boundary.
func turnInputID(value string) turn.InputID { return turn.InputID(value) }

func (a *App) CancelTurn(ctx context.Context, req map[string]any) (map[string]any, error) {
	actor, err := a.activate(ctx, session.SessionID(stringField(req, "sessionId")))
	if err != nil {
		return nil, err
	}
	actor.mu.Lock()
	defer actor.mu.Unlock()
	if actor.runtime == nil {
		return nil, connect.NewError(connect.CodeFailedPrecondition, errors.New("provider is not configured"))
	}
	surface, err := chatlog.ReadSurface(ctx, actor.writer.Projections(), actor.writer.SessionID())
	if err != nil {
		return nil, err
	}
	withdrawn := 0
	queue, _, err := inbox.Read(ctx, actor.writer.Projections(), actor.writer.SessionID())
	if err != nil {
		return nil, err
	}
	parts := make([]unit.Part, 0, len(queue.Pending))
	for _, item := range queue.Items() {
		parts = append(parts, inbox.Settle(item.Key(), inbox.Cancelled, ""))
		withdrawn++
	}
	for _, input := range surface.SubmittedInputs() {
		parts = append(parts, chatlog.WithdrawInput(turn.InputID(input.ID), "cancelled by user"))
		withdrawn++
	}
	maintenance, err := compaction.Read(ctx, actor.writer.Projections(), actor.writer.SessionID())
	if err != nil {
		return nil, err
	}
	if maintenance.Pending != "" {
		parts = append(parts, compaction.Finish(compaction.FinishedPayload{
			ID: maintenance.Pending, Status: compaction.Failed,
			Code: "cancelled", Message: "cancelled by user",
		}))
	}
	if len(parts) > 0 {
		if err = commitInbox(ctx, actor, parts...); err != nil {
			return nil, err
		}
	}
	_, stopped, err := actor.runtime.Stop(ctx, "cancelled by user")
	actor.busy = true
	wake(actor)
	return map[string]any{"stopped": stopped || maintenance.Pending != "", "withdrawn": withdrawn}, err
}
func (a *App) RespondToTool(ctx context.Context, req map[string]any) (map[string]any, error) {
	sid := session.SessionID(stringField(req, "sessionId"))
	actor, err := a.activate(ctx, sid)
	if err != nil {
		return nil, err
	}
	actor.mu.Lock()
	defer actor.mu.Unlock()
	responseID := stringField(req, "responseId")
	response, policy, found, err := a.pendingToolResponse(ctx, actor, responseID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, connect.NewError(connect.CodeNotFound, errors.New("approval is no longer pending"))
	}
	approved, ok := req["approved"].(bool)
	if !ok {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("approved is required"))
	}
	if approved {
		mode, modeErr := a.permissionModeForTurn(ctx, sid, response.TurnID)
		if modeErr != nil {
			return nil, modeErr
		}
		if mode.denies(policy) {
			return nil, approvalDeniedError()
		}
	}
	if err = a.commitToolResponse(ctx, actor, response, approved); err != nil {
		return nil, err
	}
	actor.busy = true
	wake(actor)
	return map[string]any{"status": "accepted"}, nil
}
