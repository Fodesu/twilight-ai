package connectrpc

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	"github.com/felinics/twilight/agent/contracts"
)

const (
	commandServiceName = "twilight.agent.machine.v1.AgentMachineCommandService"
	queryServiceName   = "twilight.agent.machine.v1.AgentQueryService"
)

// NewHandler exposes the distributed Command and Query services over Connect RPC.
func NewHandler(command contracts.AgentMachineCommandService, query contracts.AgentQueryService) http.Handler {
	mux := http.NewServeMux()
	registerUnary(mux, commandServiceName, "StartSession", command.StartSession)
	registerUnary(mux, commandServiceName, "SubmitCommand", command.SubmitCommand)
	registerUnary(mux, commandServiceName, "CancelTurn", command.CancelTurn)
	registerUnary(mux, commandServiceName, "StopSession", command.StopSession)
	registerUnary(mux, commandServiceName, "ResumeSession", command.ResumeSession)
	registerUnary(mux, commandServiceName, "RespondApproval", command.RespondApproval)
	registerUnary(mux, commandServiceName, "AskUser", command.AskUser)
	registerUnary(mux, commandServiceName, "AnswerWait", command.AnswerWait)
	registerUnary(mux, commandServiceName, "RejectWait", command.RejectWait)
	registerUnary(mux, queryServiceName, "GetSession", query.GetSession)
	registerUnary(mux, queryServiceName, "GetCommandStatus", query.GetCommandStatus)
	registerUnary(mux, queryServiceName, "GetEvents", query.GetEvents)
	registerUnary(mux, queryServiceName, "GetWait", query.GetWait)
	registerUnary(mux, queryServiceName, "ListPendingWaits", query.ListPendingWaits)
	return mux
}

func registerUnary[Req, Res any](mux *http.ServeMux, service, method string, fn func(context.Context, *Req) (*Res, error)) {
	procedure := "/" + service + "/" + method
	mux.Handle(procedure, connect.NewUnaryHandler(procedure,
		func(ctx context.Context, request *connect.Request[Req]) (*connect.Response[Res], error) {
			response, err := fn(ctx, request.Msg)
			if err != nil {
				return nil, asConnectError(err)
			}
			return connect.NewResponse(response), nil
		}),
	)
}
