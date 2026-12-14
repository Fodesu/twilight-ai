package localapp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/felinics/twilight/agent/server/inbox"
	"github.com/felinics/twilight/agent/server/storage"
	"github.com/felinics/twilight/agentcore/driver"
	"github.com/felinics/twilight/agentcore/executor"
	"github.com/felinics/twilight/agentcore/preset"
	"github.com/felinics/twilight/agentcore/prompt"
	coreruntime "github.com/felinics/twilight/agentcore/runtime"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/session/writer"
	"github.com/felinics/twilight/agentcore/testutil/local"
	"github.com/felinics/twilight/agentcore/testutil/sdkconv"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/effect"
	"github.com/felinics/twilight/sdk"
	"github.com/google/uuid"
)

// Options binds process dependencies. A nil Model keeps durable session APIs
// available while provider configuration is being installed.
type Options struct {
	Workspace string
	Model     local.ModelInvoker
	// ProviderCacheID scopes discovery by endpoint and authentication identity.
	ProviderCacheID string
	ModelID         string
	ContextWindow   int
	MCPServers      []MCPServer
}

type MCPServer struct {
	Name    string
	Command string
	Args    []string
	Env     map[string]string
}

type activation struct {
	mu        sync.Mutex
	handle    session.Handle
	writer    writer.Writer
	runtime   *coreruntime.SessionRuntime
	wake      chan struct{}
	busy      bool
	closed    bool
	lastError string
}

func (a *App) configure(dataDir string, options Options) error {
	a.settings = storage.Settings{Records: storage.Records{Root: filepath.Join(dataDir, "records")}}
	a.titles = storage.Titles{Records: a.settings.Records}
	if options.Workspace == "" {
		options.Workspace = "."
	}
	workspace, err := filepath.Abs(options.Workspace)
	if err != nil {
		return err
	}
	a.workspace = workspace
	if options.Model == nil {
		return nil
	}
	if options.ModelID == "" {
		return errors.New("model identity is required")
	}
	if options.ContextWindow == 0 {
		options.ContextWindow = 128000
	}
	if options.ContextWindow < 16384 {
		return errors.New("context window must be at least 16384 tokens")
	}
	host, tools, err := newTools(options.Workspace, filepath.Join(dataDir, "outputs"))
	if err != nil {
		return err
	}
	host.permissionMode = func(ctx context.Context, sid turn.Scope, turnID turn.TurnID) (PermissionMode, error) {
		return a.permissionModeForTurn(ctx, session.SessionID(sid), turnID)
	}
	host.onChange = func() { a.sessionVersion.Add(1) }
	host.onComplete = a.completeBackgroundShell
	a.tools = host
	a.workspace = host.path
	for _, server := range options.MCPServers {
		mcpTools, clientSession, connectErr := connectMCPServer(a.ctx, server)
		if connectErr != nil {
			return fmt.Errorf("connect MCP server %q: %w", server.Name, connectErr)
		}
		a.mcpSessions = append(a.mcpSessions, clientSession)
		tools = append(tools, mcpTools...)
	}
	if len(options.MCPServers) > 0 {
		searchTool, searchErr := newMCPToolSearch(tools)
		if searchErr != nil {
			return searchErr
		}
		tools = append(tools, searchTool)
	}
	// One data directory belongs to one workspace. Frozen execution targets
	// must continue to identify the same files after a daemon restart.
	workspaceFile := filepath.Join(dataDir, "workspace")
	if raw, e := os.ReadFile(workspaceFile); e == nil {
		if string(raw) != host.path {
			return fmt.Errorf("data directory belongs to workspace %s", raw)
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	} else if e = os.WriteFile(workspaceFile, []byte(host.path), 0600); e != nil {
		return e
	}
	sum := sha256.Sum256([]byte(options.ModelID))
	modelRef := turn.ModelRef("local/model/" + hex.EncodeToString(sum[:]))
	a.baseModel = modelRef
	catalog, err := local.NewCatalog(map[turn.ModelRef]local.ModelInvoker{modelRef: bindModel(options.Model)}, tools...)
	if err != nil {
		return err
	}
	a.progress = executor.NewProgressHub(512)
	a.defaultModel = options.ModelID
	if model, ok := options.Model.(*sdk.Model); ok {
		a.providerModel = model
		a.defaultModel = model.ID
		a.providerName = model.Provider.Name()
		a.models.store = storage.ModelCatalogs{Records: a.settings.Records}
		a.models.identity = options.ProviderCacheID
		if a.models.identity == "" {
			a.models.identity = options.ModelID
		}
		cached, cacheErr := a.models.store.Get(a.ctx, a.models.identity)
		if cacheErr != nil {
			slog.Warn("load model catalog cache", "error", cacheErr)
		} else {
			a.models.catalog = cached
			a.models.nextTry = cached.FetchedAt.Add(modelCatalogTTL)
		}
	}
	a.backend, err = local.NewLocalExecutor(modelCatalog{fallback: catalog, base: modelRef, defaultID: options.ModelID, model: a.providerModel}, catalog, a.progress, true)
	if err != nil {
		return err
	}
	records := storage.Records{Root: filepath.Join(dataDir, "records")}
	a.executions = storage.Executions{Records: records}
	a.worker, err = executor.NewWorker(a.ctx, a.executions, []executor.Route{local.Route(a.backend)}, executor.WorkerOptions{ID: a.owner, Progress: a.progress, Retry: executor.RetryBudget{MaxAttempts: 3, Backoff: time.Second}})
	if err != nil {
		return err
	}
	builders, err := prompt.NewCatalog(map[prompt.BuilderRef]prompt.PromptBuilderFactory{builderRef: func(p preset.AgentPreset, s prompt.Sources) prompt.Builder { return contextBuilder{p, s} }})
	if err != nil {
		return err
	}
	a.execution, err = coreruntime.NewExecution(coreruntime.ExecutionConfig{Executor: a.worker, Presets: storage.Presets{Records: records}, PromptBuilders: builders, ContextPolicy: contextPolicy{model: modelRef, window: options.ContextWindow}, TargetResolver: workspaceTarget{host.path}}, coreruntime.ExecutionSources{TurnStore: a.kernel.TurnStore, Projections: a.kernel.Projections, Content: a.kernel.Content, Frozen: a.kernel.Frozen})
	if err != nil {
		return err
	}
	p := preset.AgentPreset{Model: modelRef, PromptBuilder: preset.PromptBuilderRef(builderRef), SystemPrompt: "You are a coding agent working in " + host.path + ". Inspect relevant files before editing. Follow AGENTS.md instructions. Use list_files and paginated read_file for discovery, search_text for text searches, and shell for validation. For commands intended to keep running asynchronously, call shell with background=true. Never emulate background execution with &, nohup, or disown because those child processes are not managed or visible in the TUI. Page truncated command output with read_output. Keep tool output and context focused. Request precise edits. Report changes and validation accurately.", Scheduling: turn.ToolScheduling{MaxParallel: 4}}
	for _, tool := range tools {
		def, e := sdkconv.FreezeToolDefinition(tool.Definition())
		if e != nil {
			return e
		}
		contract := preset.ToolContract{Ref: tool.Ref(), Definition: def, Policy: tool.ResponsePolicy(), Replay: tool.Replay(), Placement: tool.Placement()}
		if _, discovered := tool.(*mcpExecutable); discovered {
			contract.Exposure = preset.ToolExposureOnSearch
		}
		p.Tools = append(p.Tools, contract)
	}
	// Workspace instructions are frozen with each preset version.
	if raw, e := host.root.ReadFile("AGENTS.md"); e == nil {
		p.SystemPrompt += "\nWorkspace instructions\n" + string(raw)
	}
	a.preset, err = a.execution.Presets.Register("local", p)
	if err != nil {
		return err
	}
	a.wg.Add(1)
	go a.watchSettlements()
	return nil
}

func (a *App) activate(ctx context.Context, sid session.SessionID) (*activation, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.ctx.Err() != nil {
		return nil, errors.New("agent is closing")
	}
	if actor := a.active[sid]; actor != nil {
		actor.mu.Lock()
		closed := actor.closed
		actor.mu.Unlock()
		if !closed {
			return actor, nil
		}
	}
	handle, err := a.store.Open(ctx, sid, session.OpenOptions{Owner: a.owner, LeaseDuration: 30 * time.Second})
	if err != nil {
		return nil, err
	}
	w, err := a.kernel.Writers.Bind(ctx, handle)
	if err != nil {
		handle.Close(context.Background())
		return nil, err
	}
	actor := &activation{handle: handle, writer: w, wake: make(chan struct{}, 1)}
	if a.execution != nil {
		var selection storage.SessionSettings
		selection, err = a.settings.Get(ctx, sid)
		if err == nil {
			actor.runtime, err = a.runtimeFor(actor, selection)
		}
		if err != nil {
			w.Close(context.Background())
			handle.Close(context.Background())
			return nil, err
		}
	}
	a.active[sid] = actor
	a.wg.Add(1)
	go a.drive(actor)
	return actor, nil
}
func (a *App) drive(actor *activation) {
	defer a.wg.Done()
	heartbeat := time.NewTicker(10 * time.Second)
	defer heartbeat.Stop()
	retry := time.NewTimer(time.Hour)
	if !retry.Stop() {
		<-retry.C
	}
	defer retry.Stop()
	var retryC <-chan time.Time
	scheduleRetry := func(delay time.Duration) {
		if !retry.Stop() {
			select {
			case <-retry.C:
			default:
			}
		}
		retry.Reset(delay)
		retryC = retry.C
	}
	defer func() {
		actor.mu.Lock()
		defer actor.mu.Unlock()
		actor.closed = true
		_ = actor.writer.Close(context.Background())
		_ = actor.handle.Close(context.Background())
	}()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-heartbeat.C:
			actor.mu.Lock()
			err := actor.handle.Renew(a.ctx)
			if err != nil {
				actor.lastError = err.Error()
			}
			actor.mu.Unlock()
			if err != nil {
				return
			}
			continue
		case <-actor.wake:
		case <-retryC:
			retryC = nil
		}
		actor.mu.Lock()
		if actor.runtime == nil {
			actor.mu.Unlock()
			continue
		}
		// A bounded time slice yields the writer to input, cancellation and approvals.
		continueSoon := false
		for steps := 0; steps < 4; steps++ {
			waiting, err := a.reconcileCancelledCompactions(a.ctx, actor)
			if err != nil {
				actor.lastError = err.Error()
				actor.busy = true
				scheduleRetry(time.Second)
				break
			}
			if waiting {
				actor.busy = true
				break
			}
			if err := a.dispatchInbox(a.ctx, actor); err != nil {
				actor.lastError = err.Error()
				actor.busy = true
				scheduleRetry(time.Second)
				break
			}
			result, err := actor.runtime.Step(a.ctx)
			if err != nil {
				actor.lastError = err.Error()
				actor.busy = errors.Is(err, effect.ErrDispatchRetryable)
				if actor.busy {
					scheduleRetry(time.Second)
				}
				if errors.Is(err, driver.ErrSummaryFailed) {
					// The compact barrier has a durable failure disposition.
					// Later inbox requests can now proceed against the retained context.
					queue, _, readErr := inbox.Read(a.ctx, actor.writer.Projections(), actor.writer.SessionID())
					actor.busy = readErr == nil && len(queue.Pending) > 0
					if actor.busy {
						scheduleRetry(time.Second)
					}
				}
				break
			}
			if result.Disposition == driver.Waiting {
				resolved, resolveErr := a.autoResolveApprovals(a.ctx, actor)
				if resolveErr != nil {
					actor.lastError = resolveErr.Error()
					actor.busy = true
					scheduleRetry(time.Second)
					break
				}
				if resolved > 0 {
					actor.lastError = ""
					actor.busy = true
					if steps == 3 {
						continueSoon = true
					}
					continue
				}
			}
			actor.lastError = ""
			if result.Disposition == driver.Finished {
				queue, _, queueErr := inbox.Read(a.ctx, actor.writer.Projections(), actor.writer.SessionID())
				if queueErr != nil {
					actor.lastError = queueErr.Error()
					actor.busy = true
					scheduleRetry(time.Second)
					break
				}
				if len(queue.Pending) > 0 {
					result.Disposition = driver.Continue
				}
			}
			actor.busy = result.Disposition != driver.Finished
			if result.Disposition == driver.Waiting {
				work, inspectErr := coreruntime.Inspect(a.ctx, actor.writer.Projections(), actor.writer.SessionID())
				if inspectErr == nil {
					actor.busy = work.Ready || work.Pending
					if work.Ready {
						scheduleRetry(100 * time.Millisecond)
					}
				} else {
					actor.lastError = inspectErr.Error()
					actor.busy = true
					scheduleRetry(time.Second)
				}
			}
			if result.Disposition != driver.Continue {
				break
			}
			if steps == 3 {
				continueSoon = true
			}
		}
		actor.mu.Unlock()
		if continueSoon {
			scheduleRetry(10 * time.Millisecond)
		}
	}
}

// watchSettlements is one subscription for the App's Worker. Settlement
// notices only wake the owning session; runtime.Step reads and commits the
// durable outcome before advancing the Turn.
func (a *App) watchSettlements() {
	defer a.wg.Done()
	if a.worker == nil {
		return
	}
	var port effect.SettlementPort = a.worker
	var epoch string
	var after uint64
	for a.ctx.Err() == nil {
		err := port.Settlements(a.ctx, epoch, after, func(settlement effect.Settlement) bool {
			if settlement.Key.Session == "" {
				if epoch == "" || epoch != settlement.Epoch {
					a.wakeActiveSessions()
				}
				epoch, after = settlement.Epoch, settlement.Sequence
				return true
			}
			epoch, after = settlement.Epoch, settlement.Sequence
			a.wakeSession(settlement.Key.Session)
			return true
		})
		if a.ctx.Err() != nil {
			return
		}
		if errors.Is(err, effect.ErrSettlementsEvicted) {
			epoch, after = "", 0
			continue
		}
		if err != nil {
			slog.Debug("execution settlement stream ended", "error", err)
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-a.ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (a *App) wakeSession(sid turn.Scope) {
	a.mu.Lock()
	actor := a.active[session.SessionID(sid)]
	if actor != nil {
		wake(actor)
	}
	a.mu.Unlock()
}

func (a *App) wakeActiveSessions() {
	a.mu.Lock()
	for _, actor := range a.active {
		wake(actor)
	}
	a.mu.Unlock()
}
func (a *App) resume() {
	if a.execution == nil {
		return
	}
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		var after session.SessionID
		retry := false
		for {
			page, err := a.store.ListSessions(a.ctx, after, 100)
			if err != nil {
				if a.ctx.Err() == nil {
					slog.Error("scan sessions", "error", err)
				}
				retry = true
			} else {
				for _, record := range page.Items {
					work, err := coreruntime.Inspect(a.ctx, a.kernel.Projections, record.ID)
					if err != nil {
						if a.ctx.Err() == nil {
							slog.Error("inspect session recovery", "session", record.ID, "error", err)
						}
						retry = true
						continue
					}
					queue, _, queueErr := inbox.Read(a.ctx, a.kernel.Projections, record.ID)
					if queueErr != nil {
						retry = true
						continue
					}
					if !work.Ready && !work.Pending && len(work.Responses) == 0 && len(queue.Pending) == 0 {
						continue
					}
					actor, err := a.activate(a.ctx, record.ID)
					if err != nil {
						if a.ctx.Err() == nil {
							slog.Debug("waiting to resume session", "session", record.ID, "error", err)
						}
						retry = true
						continue
					}
					actor.mu.Lock()
					actor.busy = work.Ready || work.Pending || len(queue.Pending) > 0
					actor.mu.Unlock()
					wake(actor)
				}
				if page.More {
					after = page.Next
					continue
				}
			}
			if !retry {
				return
			}
			// A crashed process leaves live leases until their fencing deadline.
			// Retry discovery instead of permanently abandoning these sessions.
			select {
			case <-a.ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
			after = ""
			retry = false
		}
	}()
}
func wake(actor *activation) {
	select {
	case actor.wake <- struct{}{}:
	default:
	}
}

func (a *App) Close() error {
	a.closeOnce.Do(func() { a.closeErr = a.close() })
	return a.closeErr
}

func (a *App) close() (closeErr error) {
	// Synchronize with activation before waiting for the last actor.
	a.mu.Lock()
	a.cancel()
	a.mu.Unlock()
	a.wg.Wait()
	defer func() {
		for _, clientSession := range a.mcpSessions {
			if err := clientSession.Close(); err != nil && closeErr == nil {
				closeErr = err
			}
		}
	}()
	// Local effects have lifetimes independent of RPC and activation contexts.
	// Cancel physical work before releasing process resources.
	if a.worker != nil {
		keys, err := a.executions.ListOwned(context.Background(), a.owner)
		if err != nil {
			return err
		}
		for _, key := range keys {
			if err = a.worker.Cancel(context.Background(), key); err != nil {
				slog.Error("cancel execution during shutdown", "error", err)
			}
		}
		a.worker.Close()
		deadline := time.Now().Add(5 * time.Second)
		for a.backend.InFlight() > 0 {
			if time.Now().After(deadline) {
				return errors.New("local effects did not stop within shutdown deadline")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if a.tools != nil {
		a.tools.stopBackground()
		_ = a.tools.root.Close()
	}
	return a.kernel.Close(context.Background())
}

func ownerID() string { return "agentd/" + uuid.NewString() }
