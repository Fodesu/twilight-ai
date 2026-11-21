package localapp

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/config"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/provider/openai/completions"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestProviderDiscoveryCacheOverConnect(t *testing.T) {
	var requests atomic.Int32
	var fail atomic.Bool
	entered := make(chan struct{}, 32)
	var gateMu sync.Mutex
	var gate <-chan struct{}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		gateMu.Lock()
		wait := gate
		gateMu.Unlock()
		entered <- struct{}{}
		if wait != nil {
			select {
			case <-wait:
			case <-r.Context().Done():
				return
			}
		}
		if fail.Load() {
			http.Error(w, "offline", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[{"id":"base"},{"id":"other"},{"id":"other"}]}`)
	}))
	defer provider.Close()
	data, workspace := t.TempDir(), t.TempDir()
	c := config.Default()
	c.Provider, c.BaseURL = "openai-completions", provider.URL
	identity := ProviderCacheIdentity(c, "credential-a")
	options := Options{Workspace: workspace, Model: completions.New(completions.WithAPIKey("credential-a"), completions.WithBaseURL(provider.URL)).ChatModel("base"), ModelID: "cache-fixture", ProviderCacheID: identity}
	app, err := OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer func() { server.Close(); app.Close() }()
	client := func() *connect.Client[structpb.Struct, structpb.Struct] {
		return connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient, server.URL+"/twilight.agent.v1.AgentService/ListModels", connect.WithProtoJSON())
	}
	coldRelease := make(chan struct{})
	gateMu.Lock()
	gate = coldRelease
	gateMu.Unlock()
	readerContext, cancelReader := context.WithCancel(context.Background())
	defer cancelReader()
	cancelled := make(chan error, 1)
	go func() {
		_, err := client().CallUnary(readerContext, connect.NewRequest(&structpb.Struct{}))
		cancelled <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("discovery did not start")
	}
	cancelReader()
	if err := <-cancelled; connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("disconnected reader: %v", err)
	}
	results := make(chan error, 16)
	for range 16 {
		go func(client *connect.Client[structpb.Struct, structpb.Struct]) {
			_, err := client.CallUnary(context.Background(), connect.NewRequest(&structpb.Struct{}))
			results <- err
		}(client())
	}
	close(coldRelease)
	for range 16 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if requests.Load() != 1 {
		t.Fatalf("concurrent cold discovery made %d requests", requests.Load())
	}
	for range 3 {
		rpcFeature(t, server.URL, "CreateSession", nil)
		catalog := rpcFeature(t, server.URL, "ListModels", nil)
		if len(catalog["models"].([]any)) != 2 {
			t.Fatalf("catalog: %v", catalog)
		}
	}
	if requests.Load() != 1 {
		t.Fatal("fresh discovery reached the network")
	}
	server.Close()
	app.Close()
	options.Model = completions.New(completions.WithAPIKey("credential-a"), completions.WithBaseURL(provider.URL)).ChatModel("new-default")
	app, err = OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	server = httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	catalog := rpcFeature(t, server.URL, "ListModels", nil)
	if requests.Load() != 1 || len(catalog["models"].([]any)) != 3 {
		t.Fatalf("restart/default model discarded cache: %v, requests %d", catalog, requests.Load())
	}
	// Expired entries return immediately while one background refresh blocks.
	staleRelease := make(chan struct{})
	gateMu.Lock()
	gate = staleRelease
	gateMu.Unlock()
	fail.Store(true)
	app.models.mu.Lock()
	app.models.nextTry = time.Time{}
	app.models.catalog.FetchedAt = time.Now().Add(-2 * modelCatalogTTL)
	app.models.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	response, err := client().CallUnary(ctx, connect.NewRequest(&structpb.Struct{}))
	if err != nil {
		close(staleRelease)
		t.Fatalf("stale read waited for network: %v", err)
	}
	if response.Msg.AsMap()["refreshing"] != true || response.Msg.AsMap()["stale"] != true {
		t.Fatalf("stale metadata: %v", response.Msg)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("stale refresh did not start")
	}
	app.models.mu.Lock()
	done := app.models.loading
	app.models.mu.Unlock()
	close(staleRelease)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("failed refresh did not finish")
	}
	catalog = rpcFeature(t, server.URL, "ListModels", nil)
	if len(catalog["models"].([]any)) != 3 || catalog["warning"] == "" || requests.Load() != 2 {
		t.Fatalf("failed refresh lost cache or ignored backoff: %v, requests %d", catalog, requests.Load())
	}
	// Changing the credential partitions the catalog even at the same URL.
	server.Close()
	app.Close()
	options.ProviderCacheID = ProviderCacheIdentity(c, "credential-b")
	app, err = OpenWithOptions(data, options)
	if err != nil {
		t.Fatal(err)
	}
	server = httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	catalog = rpcFeature(t, server.URL, "ListModels", nil)
	if len(catalog["models"].([]any)) != 1 || requests.Load() != 3 {
		t.Fatalf("credential change reused old catalog: %v", catalog)
	}
	fail.Store(false)
	app.models.mu.Lock()
	app.models.nextTry = time.Time{}
	app.models.mu.Unlock()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		catalog = rpcFeature(t, server.URL, "ListModels", nil)
		if catalog["warning"] == nil && requests.Load() == 4 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(catalog["models"].([]any)) != 3 || catalog["warning"] != nil || requests.Load() != 4 {
		t.Fatalf("failed discovery could not recover: %v, requests %d", catalog, requests.Load())
	}
}
