package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	agentv1 "github.com/felinics/twilight/agent/gen/twilight/agent/v1"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/agent/server/localapp"
	"github.com/felinics/twilight/sdk"
)

type benchmarkFeatureModel struct{}

func (benchmarkFeatureModel) Generate(context.Context, sdk.Request) (sdk.ModelResult, error) {
	return sdk.ModelResult{
		Text:         "Completed benchmark prompt",
		FinishReason: sdk.FinishReasonStop,
		Usage: sdk.Usage{
			InputTokens:  100,
			OutputTokens: 10,
			TotalTokens:  110,
			InputTokenDetails: sdk.InputTokenDetail{
				NoCacheTokens:    65,
				CacheReadTokens:  25,
				CacheWriteTokens: 10,
			},
		},
	}, nil
}

func TestBenchmarkRequestCollectsConnectTranscriptUsage(t *testing.T) {
	app, err := localapp.OpenWithOptions(t.TempDir(), localapp.Options{
		Workspace: t.TempDir(),
		Model:     benchmarkFeatureModel{},
		ModelID:   "feature-model",
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := app.Close(); err != nil {
			t.Error(err)
		}
	})
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	t.Cleanup(server.Close)

	makeClient := func(method string) string {
		return server.URL + servicePath + method
	}
	createClient := connect.NewClient[agentv1.CreateSessionRequest, agentv1.CreateSessionResponse](http.DefaultClient, makeClient("CreateSession"), connect.WithProtoJSON())
	settingsClient := connect.NewClient[agentv1.GetSessionSettingsRequest, agentv1.GetSessionSettingsResponse](http.DefaultClient, makeClient("GetSessionSettings"), connect.WithProtoJSON())
	sendClient := connect.NewClient[agentv1.SendMessageRequest, agentv1.SendMessageResponse](http.DefaultClient, makeClient("SendMessage"), connect.WithProtoJSON())
	transcriptClient := connect.NewClient[agentv1.GetTranscriptRequest, agentv1.GetTranscriptResponse](http.DefaultClient, makeClient("GetTranscript"), connect.WithProtoJSON())
	cancelClient := connect.NewClient[agentv1.CancelTurnRequest, agentv1.CancelTurnResponse](http.DefaultClient, makeClient("CancelTurn"), connect.WithProtoJSON())
	approveClient := connect.NewClient[agentv1.RespondToToolRequest, agentv1.RespondToToolResponse](http.DefaultClient, makeClient("RespondToTool"), connect.WithProtoJSON())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, _, model, err := runSample(ctx, 1, false, false, "benchmark prompt", createClient,
		settingsClient, sendClient, transcriptClient, cancelClient, approveClient)
	if err != nil {
		t.Fatal(err)
	}
	if model != "feature-model" {
		t.Fatalf("model = %q, want feature-model", model)
	}
	if result.ModelSteps != 1 || result.Usage.InputTokens != 100 || result.Usage.OutputTokens != 10 ||
		result.Usage.CacheReadTokens != 25 || result.Usage.CacheWriteTokens != 10 ||
		result.Usage.CacheMissTokens != 75 || result.Usage.UncachedInputTokens != 65 {
		t.Fatalf("benchmark sample = %+v", result)
	}
	if len(result.ModelRequests) != 1 {
		t.Fatalf("model requests = %+v, want one request", result.ModelRequests)
	}
	request := result.ModelRequests[0]
	if request.EntryID == "" || request.CacheMissTokens != 75 || request.UncachedInputTokens != 65 ||
		request.CacheReadFraction == nil || *request.CacheReadFraction != 0.25 {
		t.Fatalf("model request cache usage = %+v", request)
	}
	if result.TurnMillis <= 0 || result.ObservedMillis <= 0 || result.CacheReadFraction == nil || *result.CacheReadFraction != 0.25 {
		t.Fatalf("benchmark timing or cache fraction = %+v", result)
	}
}
