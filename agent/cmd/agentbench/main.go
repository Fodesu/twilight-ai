package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/config"
	agentv1 "github.com/felinics/twilight/agent/gen/twilight/agent/v1"
	"github.com/felinics/twilight/agent/localtls"
	"google.golang.org/protobuf/types/known/structpb"
)

const servicePath = "/twilight.agent.v1.AgentService/"

type options struct {
	rpc     string
	ca      string
	runs    int
	warmup  int
	yes     bool
	timeout time.Duration
	prompt  string
}

type sample struct {
	Index             int            `json:"index"`
	Warmup            bool           `json:"warmup"`
	SessionID         string         `json:"sessionId"`
	ObservedMillis    float64        `json:"observedMillis"`
	TurnMillis        float64        `json:"turnMillis"`
	ModelSteps        int            `json:"modelSteps"`
	Usage             usage          `json:"usage"`
	CacheReadFraction *float64       `json:"cacheReadFraction,omitempty"`
	ModelRequests     []modelRequest `json:"modelRequests"`
}

type usage struct {
	InputTokens         int `json:"inputTokens"`
	OutputTokens        int `json:"outputTokens"`
	CacheReadTokens     int `json:"cacheReadTokens"`
	CacheWriteTokens    int `json:"cacheWriteTokens"`
	CacheMissTokens     int `json:"cacheMissTokens"`
	UncachedInputTokens int `json:"uncachedInputTokens"`
}

type modelRequest struct {
	Index               int      `json:"index"`
	EntryID             string   `json:"entryId"`
	InputTokens         int      `json:"inputTokens"`
	OutputTokens        int      `json:"outputTokens"`
	CacheReadTokens     int      `json:"cacheReadTokens"`
	CacheWriteTokens    int      `json:"cacheWriteTokens"`
	CacheMissTokens     int      `json:"cacheMissTokens"`
	UncachedInputTokens int      `json:"uncachedInputTokens"`
	CacheReadFraction   *float64 `json:"cacheReadFraction,omitempty"`
}

type distribution struct {
	Count int     `json:"count"`
	Mean  float64 `json:"meanMillis"`
	P50   float64 `json:"p50Millis"`
	P95   float64 `json:"p95Millis"`
}

type report struct {
	GeneratedAt         time.Time    `json:"generatedAt"`
	RPC                 string       `json:"rpc"`
	Workspace           string       `json:"workspace"`
	Provider            string       `json:"provider"`
	Model               string       `json:"model"`
	Prompt              string       `json:"prompt"`
	WarmupCount         int          `json:"warmupCount"`
	RequestedRuns       int          `json:"requestedRuns"`
	ApproveTools        bool         `json:"approveTools"`
	InputTokens         int          `json:"inputTokens"`
	OutputTokens        int          `json:"outputTokens"`
	CacheReadTokens     int          `json:"cacheReadTokens"`
	CacheWriteTokens    int          `json:"cacheWriteTokens"`
	CacheMissTokens     int          `json:"cacheMissTokens"`
	UncachedInputTokens int          `json:"uncachedInputTokens"`
	CacheReadFraction   *float64     `json:"cacheReadFraction,omitempty"`
	TurnDuration        distribution `json:"turnDuration"`
	ObservedDuration    distribution `json:"observedDuration"`
	Samples             []sample     `json:"samples"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "agentbench:", err)
		os.Exit(1)
	}
}

func run() error {
	settings, err := parseOptions(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	endpoint := strings.TrimRight(settings.rpc, "/")
	if !strings.HasPrefix(endpoint, "http://") && !strings.HasPrefix(endpoint, "https://") {
		return errors.New("--rpc must be an HTTP(S) URL")
	}
	rpcClient := http.DefaultClient
	parsedEndpoint, _ := url.Parse(endpoint)
	if parsedEndpoint.Scheme == "https" && loopbackHost(parsedEndpoint.Hostname()) {
		rpcClient, err = localtls.HTTPClient(settings.ca)
		if err != nil {
			return fmt.Errorf("load local CA: %w", err)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	statusClient := connect.NewClient[agentv1.GetStatusRequest, agentv1.GetStatusResponse](
		rpcClient,
		endpoint+servicePath+"GetStatus",
		connect.WithProtoJSON(),
	)
	statusResponse, err := statusClient.CallUnary(ctx, connect.NewRequest(&agentv1.GetStatusRequest{}))
	if err != nil {
		return fmt.Errorf("get server status: %w", err)
	}
	if !statusResponse.Msg.GetProviderConfigured() {
		return errors.New("server has no configured provider")
	}

	createClient := connect.NewClient[agentv1.CreateSessionRequest, agentv1.CreateSessionResponse](
		rpcClient,
		endpoint+servicePath+"CreateSession",
		connect.WithProtoJSON(),
	)
	settingsClient := connect.NewClient[agentv1.GetSessionSettingsRequest, agentv1.GetSessionSettingsResponse](
		rpcClient,
		endpoint+servicePath+"GetSessionSettings",
		connect.WithProtoJSON(),
	)
	sendClient := connect.NewClient[agentv1.SendMessageRequest, agentv1.SendMessageResponse](
		rpcClient,
		endpoint+servicePath+"SendMessage",
		connect.WithProtoJSON(),
	)
	transcriptClient := connect.NewClient[agentv1.GetTranscriptRequest, agentv1.GetTranscriptResponse](
		rpcClient,
		endpoint+servicePath+"GetTranscript",
		connect.WithProtoJSON(),
	)
	cancelClient := connect.NewClient[agentv1.CancelTurnRequest, agentv1.CancelTurnResponse](
		rpcClient,
		endpoint+servicePath+"CancelTurn",
		connect.WithProtoJSON(),
	)
	approveClient := connect.NewClient[agentv1.RespondToToolRequest, agentv1.RespondToToolResponse](
		rpcClient,
		endpoint+servicePath+"RespondToTool",
		connect.WithProtoJSON(),
	)
	result := report{
		GeneratedAt:   time.Now().UTC(),
		RPC:           endpoint,
		Workspace:     statusResponse.Msg.GetWorkspace(),
		Prompt:        settings.prompt,
		WarmupCount:   settings.warmup,
		RequestedRuns: settings.runs,
		ApproveTools:  settings.yes,
		Samples:       make([]sample, 0, settings.warmup+settings.runs),
	}
	for i := 0; i < settings.warmup+settings.runs; i++ {
		ctx, cancel := context.WithTimeout(ctx, settings.timeout)
		item, provider, model, err := runSample(ctx, i+1, i < settings.warmup, settings.yes, settings.prompt,
			createClient, settingsClient, sendClient, transcriptClient, cancelClient, approveClient)
		cancel()
		if err != nil {
			return fmt.Errorf("sample %d: %w", i+1, err)
		}
		if result.Provider == "" {
			result.Provider = provider
			result.Model = model
		}
		result.Samples = append(result.Samples, item)
	}

	measured := make([]sample, 0, settings.runs)
	for _, item := range result.Samples {
		if item.Warmup {
			continue
		}
		measured = append(measured, item)
		result.InputTokens += item.Usage.InputTokens
		result.OutputTokens += item.Usage.OutputTokens
		result.CacheReadTokens += item.Usage.CacheReadTokens
		result.CacheWriteTokens += item.Usage.CacheWriteTokens
		result.CacheMissTokens += item.Usage.CacheMissTokens
		result.UncachedInputTokens += item.Usage.UncachedInputTokens
	}
	if result.InputTokens > 0 {
		fraction := float64(result.CacheReadTokens) / float64(result.InputTokens)
		result.CacheReadFraction = &fraction
	}
	result.TurnDuration = summarize(measured, func(item sample) float64 { return item.TurnMillis })
	result.ObservedDuration = summarize(measured, func(item sample) float64 { return item.ObservedMillis })
	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		return fmt.Errorf("encode report: %w", err)
	}
	_, err = fmt.Fprintln(os.Stdout, string(encoded))
	return err
}

func parseOptions(args []string) (options, error) {
	rpc := os.Getenv("TWILIGHT_AGENT_RPC")
	if rpc == "" {
		rpc = "https://127.0.0.1:7337"
	}
	configPath, err := config.DefaultPath()
	if err != nil {
		return options{}, err
	}
	flags := flag.NewFlagSet("agentbench", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	settings := options{}
	flags.StringVar(&settings.rpc, "rpc", rpc, "agent server URL")
	flags.StringVar(&settings.ca, "ca", localtls.CAPath(configPath), "private CA for a loopback HTTPS server")
	flags.IntVar(&settings.runs, "runs", 5, "measured requests")
	flags.IntVar(&settings.warmup, "warmup", 1, "warm-up requests excluded from summary")
	flags.BoolVar(&settings.yes, "yes", false, "approve requested tool executions for every sample")
	flags.DurationVar(&settings.timeout, "timeout", 5*time.Minute, "timeout per request")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	if len(flags.Args()) != 1 || strings.TrimSpace(flags.Arg(0)) == "" {
		return options{}, errors.New("usage: agentbench [flags] PROMPT")
	}
	if settings.runs <= 0 || settings.warmup < 0 || settings.timeout <= 0 {
		return options{}, errors.New("runs and timeout must be positive, and warmup cannot be negative")
	}
	settings.prompt = flags.Arg(0)
	return settings, nil
}

func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func runSample(
	ctx context.Context,
	index int,
	warmup bool,
	approveTools bool,
	prompt string,
	createClient *connect.Client[agentv1.CreateSessionRequest, agentv1.CreateSessionResponse],
	settingsClient *connect.Client[agentv1.GetSessionSettingsRequest, agentv1.GetSessionSettingsResponse],
	sendClient *connect.Client[agentv1.SendMessageRequest, agentv1.SendMessageResponse],
	transcriptClient *connect.Client[agentv1.GetTranscriptRequest, agentv1.GetTranscriptResponse],
	cancelClient *connect.Client[agentv1.CancelTurnRequest, agentv1.CancelTurnResponse],
	approveClient *connect.Client[agentv1.RespondToToolRequest, agentv1.RespondToToolResponse],
) (sample, string, string, error) {
	created, err := createClient.CallUnary(ctx, connect.NewRequest(&agentv1.CreateSessionRequest{}))
	if err != nil {
		return sample{}, "", "", fmt.Errorf("create session: %w", err)
	}
	sessionID := created.Msg.GetSessionId()
	configured, err := settingsClient.CallUnary(ctx, connect.NewRequest(&agentv1.GetSessionSettingsRequest{SessionId: sessionID}))
	if err != nil {
		return sample{}, "", "", fmt.Errorf("get session settings: %w", err)
	}
	started := time.Now()
	_, err = sendClient.CallUnary(ctx, connect.NewRequest(&agentv1.SendMessageRequest{
		SessionId: sessionID,
		InputId:   fmt.Sprintf("agentbench-%d-%d", time.Now().UnixNano(), index),
		Text:      prompt,
	}))
	if err != nil {
		return sample{}, "", "", fmt.Errorf("send message: %w", err)
	}
	var activity *agentv1.TurnActivity
	approvedResponses := make(map[string]bool)
	poll := time.NewTicker(100 * time.Millisecond)
	defer poll.Stop()
	for {
		page, err := transcriptClient.CallUnary(ctx, connect.NewRequest(&agentv1.GetTranscriptRequest{
			SessionId: sessionID,
			Limit:     1,
		}))
		if err != nil {
			return sample{}, "", "", fmt.Errorf("get session status: %w", err)
		}
		snapshot := page.Msg
		if snapshot.GetStatus() == "approval" {
			if !approveTools {
				_, _ = cancelClient.CallUnary(ctx, connect.NewRequest(&agentv1.CancelTurnRequest{SessionId: sessionID}))
				return sample{}, "", "", errors.New("request requires tool approval; rerun with --yes to approve tool requests")
			}
			if len(snapshot.GetResponses()) == 0 {
				_, _ = cancelClient.CallUnary(ctx, connect.NewRequest(&agentv1.CancelTurnRequest{SessionId: sessionID}))
				return sample{}, "", "", errors.New("session requested approval without a pending tool response")
			}
			for _, response := range snapshot.GetResponses() {
				if approvedResponses[response.GetId()] {
					continue
				}
				approved := true
				_, err := approveClient.CallUnary(ctx, connect.NewRequest(&agentv1.RespondToToolRequest{
					SessionId:  sessionID,
					ResponseId: response.GetId(),
					Approved:   &approved,
				}))
				if err != nil {
					_, _ = cancelClient.CallUnary(ctx, connect.NewRequest(&agentv1.CancelTurnRequest{SessionId: sessionID}))
					return sample{}, "", "", fmt.Errorf("approve tool request: %w", err)
				}
				approvedResponses[response.GetId()] = true
			}
		}
		if snapshot.GetStatus() == "error" {
			return sample{}, "", "", fmt.Errorf("turn failed: %s", snapshot.GetError())
		}
		if snapshot.GetActivity() != nil {
			activity = snapshot.GetActivity()
		}
		if snapshot.GetStatus() == "idle" && activity != nil && activity.GetTurnId() != "" && activity.GetCompletedAtUnixMilli() > 0 {
			break
		}
		select {
		case <-ctx.Done():
			_, _ = cancelClient.CallUnary(context.Background(), connect.NewRequest(&agentv1.CancelTurnRequest{SessionId: sessionID}))
			return sample{}, "", "", fmt.Errorf("wait for turn completion: %w", ctx.Err())
		case <-poll.C:
		}
	}
	observedMillis := float64(time.Since(started)) / float64(time.Millisecond)
	turnMillis := activity.GetCompletedAtUnixMilli() - activity.GetStartedAtUnixMilli()
	item := sample{
		Index:          index,
		Warmup:         warmup,
		SessionID:      sessionID,
		ObservedMillis: observedMillis,
		TurnMillis:     turnMillis,
		ModelRequests:  make([]modelRequest, 0),
	}
	for offset := uint32(0); ; {
		page, err := transcriptClient.CallUnary(ctx, connect.NewRequest(&agentv1.GetTranscriptRequest{
			SessionId: sessionID,
			Offset:    offset,
			Limit:     1000,
		}))
		if err != nil {
			return sample{}, "", "", fmt.Errorf("get transcript: %w", err)
		}
		for _, entry := range page.Msg.GetEntries() {
			if entry.GetKind() != "assistant" || entry.GetUsage() == nil {
				continue
			}
			item.ModelSteps++
			request := requestUsage(entry.GetId(), entry.GetUsage())
			request.Index = len(item.ModelRequests) + 1
			item.ModelRequests = append(item.ModelRequests, request)
			addRequestUsage(&item.Usage, request)
		}
		offset = page.Msg.GetNextOffset()
		if !page.Msg.GetHasMore() {
			break
		}
	}
	if item.Usage.InputTokens > 0 {
		fraction := float64(item.Usage.CacheReadTokens) / float64(item.Usage.InputTokens)
		item.CacheReadFraction = &fraction
	}
	return item, configured.Msg.GetProvider(), configured.Msg.GetModel(), nil
}

func requestUsage(entryID string, details *structpb.Struct) modelRequest {
	values := details.AsMap()
	request := modelRequest{
		EntryID:      entryID,
		InputTokens:  integer(values["inputTokens"]),
		OutputTokens: integer(values["outputTokens"]),
	}
	if tokenDetails, ok := values["inputTokenDetails"].(map[string]any); ok {
		request.CacheReadTokens = integer(tokenDetails["cacheReadTokens"])
		request.CacheWriteTokens = integer(tokenDetails["cacheWriteTokens"])
		request.UncachedInputTokens = integer(tokenDetails["noCacheTokens"])
	} else {
		request.CacheReadTokens = integer(values["cachedInputTokens"])
	}
	// Cache misses include input tokens written to cache on this request.
	request.CacheMissTokens = max(0, request.InputTokens-request.CacheReadTokens)
	if request.UncachedInputTokens == 0 {
		request.UncachedInputTokens = max(0, request.CacheMissTokens-request.CacheWriteTokens)
	}
	if request.InputTokens > 0 {
		fraction := float64(request.CacheReadTokens) / float64(request.InputTokens)
		request.CacheReadFraction = &fraction
	}
	return request
}

func addRequestUsage(total *usage, request modelRequest) {
	total.InputTokens += request.InputTokens
	total.OutputTokens += request.OutputTokens
	total.CacheReadTokens += request.CacheReadTokens
	total.CacheWriteTokens += request.CacheWriteTokens
	total.CacheMissTokens += request.CacheMissTokens
	total.UncachedInputTokens += request.UncachedInputTokens
}

func integer(value any) int {
	number, _ := value.(float64)
	return int(number)
}

func summarize(samples []sample, value func(sample) float64) distribution {
	result := distribution{Count: len(samples)}
	if len(samples) == 0 {
		return result
	}
	values := make([]float64, len(samples))
	for i, item := range samples {
		values[i] = value(item)
		result.Mean += values[i]
	}
	sort.Float64s(values)
	result.Mean /= float64(len(values))
	result.P50 = percentile(values, 0.50)
	result.P95 = percentile(values, 0.95)
	return result
}

func percentile(values []float64, percentile float64) float64 {
	index := int(float64(len(values))*percentile+0.999999) - 1
	return values[index]
}
