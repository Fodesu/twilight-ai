package localapp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	agentv1 "github.com/felinics/twilight/agent/gen/twilight/agent/v1"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/provider/openai/completions"
	"github.com/felinics/twilight/sdk"
)

func TestProviderStreamOverConnect(t *testing.T) {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model  string `json:"model"`
			Stream bool   `json:"stream"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if req.Model != "fixture-model" || !req.Stream {
			t.Errorf("provider request: %+v", req)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		for _, text := range []string{"Hello", " 世界"} {
			raw, _ := json.Marshal(map[string]any{"object": "chat.completion.chunk", "choices": []any{map[string]any{"index": 0, "delta": map[string]any{"content": text}}}})
			fmt.Fprintf(w, "data: %s\n\n", raw)
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
				return
			case <-time.After(150 * time.Millisecond):
			}
		}
		fmt.Fprint(w, "data: {\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}))
	defer provider.Close()
	model := completions.New(completions.WithAPIKey("fixture"), completions.WithBaseURL(provider.URL)).ChatModel("fixture-model")
	app, err := OpenWithOptions(t.TempDir(), Options{Workspace: t.TempDir(), Model: model, ModelID: "stream-fixture"})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	server := httptest.NewServer(connectrpc.NewHandler(app.Methods()))
	defer server.Close()
	sid := rpcFeature(t, server.URL, "CreateSession", nil)["sessionId"].(string)
	rpcFeature(t, server.URL, "SendMessage", map[string]any{"sessionId": sid, "text": "greet"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := connect.NewClient[agentv1.WatchSessionRequest, agentv1.WatchSessionResponse](http.DefaultClient, server.URL+"/twilight.agent.v1.AgentService/WatchSession", connect.WithProtoJSON())
	stream, err := client.CallServerStream(ctx, connect.NewRequest(&agentv1.WatchSessionRequest{SessionId: sid}))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	sawProgress, sawFinal := false, false
	var progressStep string
	for stream.Receive() {
		value := watchFeatureMap(t, stream.Msg())
		if value["type"] == "progress" && value["kind"] == "model_text_delta" {
			sawProgress = true
			step, _ := value["stepId"].(string)
			if step == "" || (progressStep != "" && progressStep != step) {
				t.Fatalf("stream changed assistant step: %q -> %q", progressStep, step)
			}
			progressStep = step
		}
		entries, _ := value["entries"].([]any)
		for _, entry := range entries {
			if entry.(map[string]any)["text"] == "Hello 世界" {
				sawFinal = true
				if entry.(map[string]any)["id"] != progressStep {
					t.Fatalf("committed assistant does not match stream step: %v", entry)
				}
			}
		}
		if value["type"] == "snapshot" && value["status"] == "idle" {
			if !sawProgress || !sawFinal {
				t.Fatalf("terminal snapshot preceded progress/final answer: %v %v", sawProgress, sawFinal)
			}
			break
		}
	}
	if err := stream.Err(); err != nil {
		t.Fatal(err)
	}
	if !sawFinal {
		t.Fatal("stream did not deliver final answer")
	}
	if binary := os.Getenv("TWILIGHT_AGENT_TEST_CLI"); binary != "" {
		configPath := filepath.Join(t.TempDir(), "config.json")
		if err := os.WriteFile(configPath, []byte(`{}`), 0o600); err != nil {
			t.Fatal(err)
		}
		var env []string
		for _, entry := range os.Environ() {
			if strings.HasPrefix(entry, "TWILIGHT_AGENT_") || strings.HasPrefix(entry, "OPENAI_API_KEY=") || strings.HasPrefix(entry, "ANTHROPIC_API_KEY=") {
				continue
			}
			env = append(env, entry)
		}
		for _, args := range [][]string{{"run", "greet"}, {"run", "greet", "--json"}} {
			cmd := exec.CommandContext(ctx, binary, append([]string{"--config", configPath, "--rpc", server.URL}, args...)...)
			cmd.Env = env
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("Rust CLI: %s %v", out, err)
			}
			if !strings.Contains(string(out), "Hello 世界") {
				t.Fatalf("Rust CLI answer: %s", out)
			}
			if args[len(args)-1] == "--json" && !strings.Contains(string(out), "model_text_delta") {
				t.Fatalf("Rust CLI progress: %s", out)
			}
		}
	}
}

type contextModel struct {
	summaries      atomic.Int32
	summaryRelease chan struct{}
}

func (m *contextModel) Generate(ctx context.Context, req sdk.Request) (sdk.ModelResult, error) {
	text := strings.Repeat("coding context ", 250)
	if strings.HasPrefix(req.System, "Summarize") {
		if m.summaries.Add(1) == 1 && m.summaryRelease != nil {
			select {
			case <-m.summaryRelease:
			case <-ctx.Done():
				return sdk.ModelResult{}, ctx.Err()
			}
		}
		text = "Goal and constraints preserved. Continue the coding task."
	}
	return sdk.ModelResult{Text: text, FinishReason: sdk.FinishReasonStop}, nil
}
func TestAutomaticContextCompaction(t *testing.T) {
	model := &contextModel{summaryRelease: make(chan struct{})}
	dataDir := t.TempDir()
	app, err := OpenWithOptions(dataDir, Options{Workspace: t.TempDir(), Model: model, ModelID: "context-model", ContextWindow: 32768})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	ctx := context.Background()
	created, _ := app.CreateSession(ctx, nil)
	sid := created["sessionId"].(string)
	pendingID := ""
	for i := 0; i < 14; i++ {
		if _, err := app.SendMessage(ctx, map[string]any{"sessionId": sid, "text": strings.Repeat("inspect files ", 150)}); err != nil {
			t.Fatal(err)
		}
		awaitFeature(t, app, sid, func(s map[string]any) bool {
			for _, item := range s["compactions"].([]any) {
				activity := item.(map[string]any)
				if activity["status"] == "pending" && pendingID == "" {
					pendingID = activity["id"].(string)
					if s["activity"].(map[string]any)["phase"] != "compacting" {
						t.Fatal("pending compaction did not update the activity phase")
					}
					close(model.summaryRelease)
				}
			}
			return s["status"] == "idle"
		})
	}
	if model.summaries.Load() == 0 {
		t.Fatal("context pressure did not trigger compaction")
	}
	if pendingID == "" {
		t.Fatal("pending compaction was missing from the transcript snapshot")
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	snapshot, err := reopened.GetTranscript(ctx, map[string]any{"sessionId": sid})
	if err != nil {
		t.Fatal(err)
	}
	summaries := 0
	completedPending := false
	for _, entry := range snapshot["entries"].([]any) {
		value := entry.(map[string]any)
		if value["kind"] == "summary" {
			summaries++
			if value["compactId"] == pendingID {
				completedPending = true
			}
		}
	}
	if summaries == 0 {
		t.Fatal("summary was missing from durable transcript")
	}
	if !completedPending || len(snapshot["compactions"].([]any)) != 0 {
		t.Fatal("completed compaction lost its identity or remained pending after restart")
	}
}
