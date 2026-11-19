package connectrpc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestConnectStatusRoundTrip(t *testing.T) {
	handler := NewHandler(Methods{GetStatus: func(_ context.Context, request map[string]any) (map[string]any, error) {
		if request["client"] != "twilight" {
			t.Fatalf("client = %v", request["client"])
		}
		return map[string]any{"ready": true, "version": "v1"}, nil
	}})
	server := httptest.NewServer(handler)
	defer server.Close()
	client := connect.NewClient[structpb.Struct, structpb.Struct](http.DefaultClient,
		server.URL+"/twilight.agent.v1.AgentService/GetStatus")
	request, err := structpb.NewStruct(map[string]any{"client": "twilight"})
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.CallUnary(context.Background(), connect.NewRequest(request))
	if err != nil {
		t.Fatal(err)
	}
	if response.Msg.AsMap()["ready"] != true || response.Msg.AsMap()["version"] != "v1" {
		t.Fatalf("response = %v", response.Msg.AsMap())
	}
}
