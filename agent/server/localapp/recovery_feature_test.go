package localapp

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/felinics/twilight/sdk"
)

type recoveryModel struct{ ready string }

func (m recoveryModel) Generate(ctx context.Context, _ sdk.Request) (sdk.ModelResult, error) {
	if m.ready != "" {
		if err := os.WriteFile(m.ready, []byte("running"), 0600); err != nil {
			return sdk.ModelResult{}, err
		}
		<-ctx.Done()
		return sdk.ModelResult{}, ctx.Err()
	}
	return sdk.ModelResult{Text: "Recovered after process termination", FinishReason: sdk.FinishReasonStop}, nil
}

func TestRecoverAfterProcessTermination(t *testing.T) {
	if data := os.Getenv("TWILIGHT_AGENT_CRASH_FIXTURE"); data != "" {
		app, err := OpenWithOptions(data, Options{Workspace: os.Getenv("TWILIGHT_AGENT_CRASH_WORKSPACE"), Model: recoveryModel{ready: filepath.Join(data, "ready")}, ModelID: "recovery-model"})
		if err != nil {
			t.Fatal(err)
		}
		defer app.Close()
		<-app.ctx.Done()
		return
	}
	data, workspace := t.TempDir(), t.TempDir()
	app, err := Open(data)
	if err != nil {
		t.Fatal(err)
	}
	created, err := app.CreateSession(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	sid := created["sessionId"].(string)
	if _, err := app.SendMessage(context.Background(), map[string]any{"sessionId": sid, "text": "recover me"}); err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	child := exec.Command(os.Args[0], "-test.run=^TestRecoverAfterProcessTermination$")
	child.Env = append(os.Environ(), "TWILIGHT_AGENT_CRASH_FIXTURE="+data, "TWILIGHT_AGENT_CRASH_WORKSPACE="+workspace)
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = child.Process.Kill(); _ = child.Wait() }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(data, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("child did not begin provider execution")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	app, err = OpenWithOptions(data, Options{Workspace: workspace, Model: recoveryModel{}, ModelID: "recovery-model"})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	deadline = time.Now().Add(40 * time.Second)
	for time.Now().Before(deadline) {
		snapshot, err := app.GetTranscript(context.Background(), map[string]any{"sessionId": sid})
		if err != nil {
			t.Fatal(err)
		}
		if snapshot["status"] == "error" {
			t.Fatalf("recovery failed: %v", snapshot)
		}
		for _, entry := range snapshot["entries"].([]any) {
			if entry.(map[string]any)["text"] == "Recovered after process termination" {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("session did not recover after its old leases expired")
}
