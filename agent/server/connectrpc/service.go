// Package connectrpc exposes the local application boundary over Connect RPC.
// The Connect service is intentionally separate from Agent Core: RPC request
// IDs, selection state and UI preferences never become durable session facts.
package connectrpc

import (
	"context"
	"errors"
	"net/http"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/structpb"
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

// NewHandler registers the AgentService Connect procedures on a private mux.
func NewHandler(methods Methods) http.Handler {
	mux := http.NewServeMux()
	register(mux, "SetSessionTitle", methods.SetSessionTitle)
	register(mux, "GenerateSessionTitle", methods.GenerateSessionTitle)
	register(mux, "GetStatus", methods.GetStatus)
	register(mux, "ListModels", methods.ListModels)
	register(mux, "GetSessionSettings", methods.GetSessionSettings)
	register(mux, "SetSessionSettings", methods.SetSessionSettings)
	register(mux, "ListSessions", methods.ListSessions)
	register(mux, "CreateSession", methods.CreateSession)
	register(mux, "GetTranscript", methods.GetTranscript)
	register(mux, "SendMessage", methods.SendMessage)
	register(mux, "CompactSession", methods.CompactSession)
	register(mux, "CancelTurn", methods.CancelTurn)
	register(mux, "RespondToTool", methods.RespondToTool)
	if methods.WatchSession != nil {
		procedure := "/" + serviceName + "/WatchSession"
		mux.Handle(procedure, connect.NewServerStreamHandler[structpb.Struct, structpb.Struct](procedure, func(ctx context.Context, req *connect.Request[structpb.Struct], stream *connect.ServerStream[structpb.Struct]) error {
			return methods.WatchSession(ctx, req.Msg.AsMap(), func(value map[string]any) error {
				msg, err := structpb.NewStruct(value)
				if err != nil {
					return err
				}
				return stream.Send(msg)
			})
		}))
	}
	return mux
}

func register(mux *http.ServeMux, name string, method func(context.Context, map[string]any) (map[string]any, error)) {
	procedure := "/" + serviceName + "/" + name
	if method == nil {
		mux.Handle(procedure, http.NotFoundHandler())
		return
	}
	handler := connect.NewUnaryHandler[structpb.Struct, structpb.Struct](procedure,
		func(ctx context.Context, req *connect.Request[structpb.Struct]) (*connect.Response[structpb.Struct], error) {
			if req.Msg == nil {
				return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("request body is required"))
			}
			out, err := method(ctx, req.Msg.AsMap())
			if err != nil {
				var connectErr *connect.Error
				if errors.As(err, &connectErr) {
					return nil, connectErr
				}
				return nil, connect.NewError(connect.CodeInternal, err)
			}
			msg, err := structpb.NewStruct(out)
			if err != nil {
				return nil, connect.NewError(connect.CodeInternal, err)
			}
			return connect.NewResponse(msg), nil
		})
	mux.Handle(procedure, handler)
}
