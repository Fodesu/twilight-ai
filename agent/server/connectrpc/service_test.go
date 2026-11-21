package connectrpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	agentv1 "github.com/felinics/twilight/agent/gen/twilight/agent/v1"
)

func TestConnectStatusRoundTrip(t *testing.T) {
	handler := NewHandler(Methods{GetStatus: func(_ context.Context, request map[string]any) (map[string]any, error) {
		if len(request) != 0 {
			t.Fatalf("request = %v", request)
		}
		return map[string]any{"status": "ready", "version": "v1", "uptimeSeconds": 12.5}, nil
	}})
	server := httptest.NewServer(handler)
	defer server.Close()
	client := connect.NewClient[agentv1.GetStatusRequest, agentv1.GetStatusResponse](http.DefaultClient,
		server.URL+"/twilight.agent.v1.AgentService/GetStatus")
	response, err := client.CallUnary(context.Background(), connect.NewRequest(&agentv1.GetStatusRequest{}))
	if err != nil {
		t.Fatal(err)
	}
	if response.Msg.Status != "ready" || response.Msg.Version != "v1" || response.Msg.UptimeSeconds != 12.5 {
		t.Fatalf("response = %v", response.Msg)
	}
}
