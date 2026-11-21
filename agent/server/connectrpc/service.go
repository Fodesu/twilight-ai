// Package connectrpc exposes the local application boundary over Connect RPC.
// The Connect service is intentionally separate from Agent Core: RPC request
// IDs, selection state and UI preferences never become durable session facts.
package connectrpc

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	agentv1 "github.com/felinics/twilight/agent/gen/twilight/agent/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const serviceName = "twilight.agent.v1.AgentService"

// Methods is the application implementation behind the declared Connect
// procedure paths. A nil method is reported as unimplemented by Connect.
type Methods struct {
	SetSessionTitle      func(context.Context, map[string]any) (map[string]any, error)
	GenerateSessionTitle func(context.Context, map[string]any) (map[string]any, error)
	ListModels           func(context.Context, map[string]any) (map[string]any, error)
	GetSessionSettings   func(context.Context, map[string]any) (map[string]any, error)
	SetSessionSettings   func(context.Context, map[string]any) (map[string]any, error)
	WatchSession         func(context.Context, map[string]any, func(map[string]any) error) error
	GetStatus            func(context.Context, map[string]any) (map[string]any, error)
	ListSessions         func(context.Context, map[string]any) (map[string]any, error)
	CreateSession        func(context.Context, map[string]any) (map[string]any, error)
	GetTranscript        func(context.Context, map[string]any) (map[string]any, error)
	SendMessage          func(context.Context, map[string]any) (map[string]any, error)
	CompactSession       func(context.Context, map[string]any) (map[string]any, error)
	CancelTurn           func(context.Context, map[string]any) (map[string]any, error)
	RespondToTool        func(context.Context, map[string]any) (map[string]any, error)
}

// NewHandler registers typed protobuf messages at the Connect boundary while
// keeping the local application implementation independent of transport DTOs.
func NewHandler(methods Methods) http.Handler {
	mux := http.NewServeMux()
	registerUnary[agentv1.SetSessionTitleRequest](mux, "SetSessionTitle", methods.SetSessionTitle,
		func() *agentv1.SetSessionTitleResponse { return &agentv1.SetSessionTitleResponse{} })
	registerUnary[agentv1.GenerateSessionTitleRequest](mux, "GenerateSessionTitle", methods.GenerateSessionTitle,
		func() *agentv1.GenerateSessionTitleResponse { return &agentv1.GenerateSessionTitleResponse{} })
	registerUnary[agentv1.GetStatusRequest](mux, "GetStatus", methods.GetStatus,
		func() *agentv1.GetStatusResponse { return &agentv1.GetStatusResponse{} })
	registerUnary[agentv1.ListModelsRequest](mux, "ListModels", methods.ListModels,
		func() *agentv1.ListModelsResponse { return &agentv1.ListModelsResponse{} })
	registerUnary[agentv1.GetSessionSettingsRequest](mux, "GetSessionSettings", methods.GetSessionSettings,
		func() *agentv1.GetSessionSettingsResponse { return &agentv1.GetSessionSettingsResponse{} })
	registerUnary[agentv1.SetSessionSettingsRequest](mux, "SetSessionSettings", methods.SetSessionSettings,
		func() *agentv1.SetSessionSettingsResponse { return &agentv1.SetSessionSettingsResponse{} })
	registerUnary[agentv1.ListSessionsRequest](mux, "ListSessions", methods.ListSessions,
		func() *agentv1.ListSessionsResponse { return &agentv1.ListSessionsResponse{} })
	registerUnary[agentv1.CreateSessionRequest](mux, "CreateSession", methods.CreateSession,
		func() *agentv1.CreateSessionResponse { return &agentv1.CreateSessionResponse{} })
	registerUnary[agentv1.GetTranscriptRequest](mux, "GetTranscript", methods.GetTranscript,
		func() *agentv1.GetTranscriptResponse { return &agentv1.GetTranscriptResponse{} })
	registerUnary[agentv1.SendMessageRequest](mux, "SendMessage", methods.SendMessage,
		func() *agentv1.SendMessageResponse { return &agentv1.SendMessageResponse{} })
	registerUnary[agentv1.CompactSessionRequest](mux, "CompactSession", methods.CompactSession,
		func() *agentv1.CompactSessionResponse { return &agentv1.CompactSessionResponse{} })
	registerUnary[agentv1.CancelTurnRequest](mux, "CancelTurn", methods.CancelTurn,
		func() *agentv1.CancelTurnResponse { return &agentv1.CancelTurnResponse{} })
	registerUnary[agentv1.RespondToToolRequest](mux, "RespondToTool", methods.RespondToTool,
		func() *agentv1.RespondToToolResponse { return &agentv1.RespondToToolResponse{} })
	registerWatch(mux, methods.WatchSession)
	return mux
}

func registerUnary[Req, Res any](
	mux *http.ServeMux,
	name string,
	method func(context.Context, map[string]any) (map[string]any, error),
	newResponse func() *Res,
) {
	procedure := "/" + serviceName + "/" + name
	if method == nil {
		mux.Handle(procedure, http.NotFoundHandler())
		return
	}
	mux.Handle(procedure, connect.NewUnaryHandler[Req, Res](procedure,
		func(ctx context.Context, request *connect.Request[Req]) (*connect.Response[Res], error) {
			input, err := messageMap(request.Msg)
			if err != nil {
				return nil, connect.NewError(connect.CodeInvalidArgument, err)
			}
			output, err := method(ctx, input)
			if err != nil {
				return nil, asConnectError(err)
			}
			response := newResponse()
			if err := mapMessage(output, response); err != nil {
				return nil, connect.NewError(connect.CodeInternal, err)
			}
			return connect.NewResponse(response), nil
		}),
	)
}

func registerWatch(mux *http.ServeMux, method func(context.Context, map[string]any, func(map[string]any) error) error) {
	procedure := "/" + serviceName + "/WatchSession"
	if method == nil {
		mux.Handle(procedure, http.NotFoundHandler())
		return
	}
	mux.Handle(procedure, connect.NewServerStreamHandler[agentv1.WatchSessionRequest, agentv1.WatchSessionResponse](procedure,
		func(ctx context.Context, request *connect.Request[agentv1.WatchSessionRequest], stream *connect.ServerStream[agentv1.WatchSessionResponse]) error {
			input, err := messageMap(request.Msg)
			if err != nil {
				return connect.NewError(connect.CodeInvalidArgument, err)
			}
			err = method(ctx, input, func(event map[string]any) error {
				eventType, _ := event["type"].(string)
				payload := make(map[string]any)
				for key, value := range event {
					if key != "type" {
						payload[key] = value
					}
				}
				response := &agentv1.WatchSessionResponse{Type: eventType}
				switch eventType {
				case "snapshot":
					response.Snapshot = &agentv1.GetTranscriptResponse{}
					if err := mapMessage(payload, response.Snapshot); err != nil {
						return err
					}
				case "progress":
					response.Progress = &agentv1.ProgressEvent{}
					if err := mapMessage(payload, response.Progress); err != nil {
						return err
					}
				default:
					return errors.New("unknown WatchSession event type")
				}
				return stream.Send(response)
			})
			if err != nil {
				return asConnectError(err)
			}
			return nil
		}),
	)
}

func messageMap(message any) (map[string]any, error) {
	protoMessage, ok := message.(proto.Message)
	if !ok {
		return nil, errors.New("request does not implement proto.Message")
	}
	raw, err := protojson.Marshal(protoMessage)
	if err != nil {
		return nil, err
	}
	var values map[string]any
	if err := json.Unmarshal(raw, &values); err != nil {
		return nil, err
	}
	return values, nil
}

func mapMessage(values map[string]any, message any) error {
	protoMessage, ok := message.(proto.Message)
	if !ok {
		return errors.New("response does not implement proto.Message")
	}
	raw, err := json.Marshal(values)
	if err != nil {
		return err
	}
	return protojson.Unmarshal(raw, protoMessage)
}

func asConnectError(err error) error {
	var connectErr *connect.Error
	if errors.As(err, &connectErr) {
		return connectErr
	}
	return connect.NewError(connect.CodeInternal, err)
}
