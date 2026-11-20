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
	"github.com/felinics/twilight/agent/server/storage"
	"github.com/felinics/twilight/agentcore/chatlog"
	"github.com/felinics/twilight/agentcore/executor"
	"github.com/felinics/twilight/agentcore/jsonstable"
	"github.com/felinics/twilight/agentcore/module"
	"github.com/felinics/twilight/agentcore/preset"
	coreruntime "github.com/felinics/twilight/agentcore/runtime"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/session/filestore"
	"github.com/felinics/twilight/agentcore/sessionkernel"
	"github.com/felinics/twilight/agentcore/testutil/local"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/schema"
	"github.com/felinics/twilight/agentcore/turn/sessionstore"
	"github.com/felinics/twilight/sdk"
	"github.com/google/uuid"
)

const (
	defaultPageSize     = 50
	transcriptByteLimit = 4 * 1024 * 1024
)

type transcriptIndex struct {
	mu       sync.Mutex
	revision uint64
	valid    bool
	ordered  []chatlog.SurfaceEntry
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
	providerName   string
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
		Modules:   []module.ModuleDescriptor{activityModule},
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
	content, err := jsonstable.FromValue(map[string]any{"text": message})
	if err != nil {
		return nil, err
	}
	placement := chatlog.PlacementNextTurn
	if stringField(req, "placement") == "steer" {
		placement = chatlog.PlacementTurn
	}
	_, err = a.kernel.Chatlog.SubmitWithPlacement(ctx, actor.writer, turnInputID(inputID), content, placement)
	if err != nil {
		return nil, err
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
	activity, activityHead, err := reader.Load(ctx, sid, activityProjection.ID, activityProjection.Version)
	if err != nil {
		return nil, err
	}
	indexValue, _ := a.indexes.LoadOrStore(sid, &transcriptIndex{})
	index := indexValue.(*transcriptIndex)
	index.mu.Lock()
	if !index.valid || index.revision != uint64(head.Next) {
		ordered := append([]chatlog.SurfaceEntry(nil), surface.EntryOrder...)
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
			if !seen[id] {
				ordered = append(ordered, chatlog.SurfaceEntry{Kind: chatlog.EntryInput, ID: string(id), Position: input.Position})
			}
			return true
		})
		sort.Slice(ordered, func(i, j int) bool { return ordered[i].Position.Less(ordered[j].Position) })
		index.ordered = ordered
		index.revision = uint64(head.Next)
		index.valid = true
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
	pageBytes := 0
	materializer := chatlog.NewMaterializer(a.kernel.Content)
	for i, ref := range ordered[offset:end] {
		entry := map[string]any{"kind": string(ref.Kind), "id": ref.ID,
			"commit": uint64(ref.Position.Commit), "index": ref.Position.Index}
		if ref.Kind == chatlog.EntryInput {
			if input, ok := surface.Inputs.Get(chatlog.InputID(ref.ID)); ok {
				var body map[string]any
				if err := input.Input.Content.Decode(&body); err == nil {
					entry["text"] = body["text"]
				}
				entry["status"] = string(input.Status)
			}
		}
		switch ref.Kind {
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
			entry["calls"] = body.Calls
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
	if work.Ready || work.Pending || work.Revision != uint64(head.Next) || activityHead.Next != head.Next {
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
	if status == "idle" {
		turns, e := sessionstore.ReadSurface(ctx, a.kernel.Projections, sid)
		if e != nil {
			return nil, e
		}
		if len(turns.Order) > 0 {
			last := turns.Turns[turns.Order[len(turns.Order)-1]]
			if failure, ok := last.Ended().(turn.TurnFailedEnd); ok {
				lastError = failure.Failure.Message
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
	out := map[string]any{"sessionId": string(sid), "entries": entries, "nextOffset": end, "hasMore": end < len(ordered), "status": status, "responses": work.Responses, "error": lastError, "revision": work.Revision, "settings": settings, "title": title.Title, "titleRevision": title.Revision, "activity": activity}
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
		GetTranscript: a.GetTranscript, SendMessage: a.SendMessage, CancelTurn: a.CancelTurn, RespondToTool: a.RespondToTool, WatchSession: a.WatchSession,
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
	for _, input := range surface.SubmittedInputs() {
		if err = a.kernel.Chatlog.Withdraw(ctx, actor.writer, turn.InputID(input.ID), "cancelled by user"); err != nil {
			return nil, err
		}
		withdrawn++
	}
	_, stopped, err := actor.runtime.Stop(ctx, "cancelled by user")
	actor.busy = true
	wake(actor)
	return map[string]any{"stopped": stopped, "withdrawn": withdrawn}, err
}
func (a *App) RespondToTool(ctx context.Context, req map[string]any) (map[string]any, error) {
	sid := session.SessionID(stringField(req, "sessionId"))
	actor, err := a.activate(ctx, sid)
	if err != nil {
		return nil, err
	}
	actor.mu.Lock()
	defer actor.mu.Unlock()
	work, err := coreruntime.Inspect(ctx, actor.writer.Projections(), sid)
	if err != nil {
		return nil, err
	}
	for _, response := range work.Responses {
		if string(response.ID) != stringField(req, "responseId") {
			continue
		}
		approved, ok := req["approved"].(bool)
		if !ok {
			return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("approved is required"))
		}
		decision := turn.ResponseDecisionRejected
		reason := "rejected by user"
		if approved {
			decision = turn.ResponseDecisionApproved
			reason = ""
		}
		digest, e := schema.Canonical().DigestToolResponseDecision(response.Kind, decision, reason)
		if e != nil {
			return nil, e
		}
		var command turn.AgentCommand = turn.RejectToolCall{StepID: response.StepID, CallID: response.CallID, ResponseID: response.ID, ResponseDigest: digest, Reason: reason}
		if approved {
			command = turn.ApproveToolCall{StepID: response.StepID, CallID: response.CallID, ResponseID: response.ID, ResponseDigest: digest}
		}
		_, e = a.kernel.Turns.Respond(ctx, actor.writer, response, command)
		if e != nil {
			return nil, e
		}
		actor.busy = true
		wake(actor)
		return map[string]any{"status": "accepted"}, nil
	}
	return nil, connect.NewError(connect.CodeNotFound, errors.New("approval is no longer pending"))
}
