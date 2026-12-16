package connectrpc

import (
	"context"
	"fmt"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/felinics/twilight/agent/machine"
	storepkg "github.com/felinics/twilight/agent/store"
	"github.com/felinics/twilight/agent/store/postgres"

	commonv1 "github.com/felinics/twilight/agent/gen/twilight/agent/common/v1"
	machinev1 "github.com/felinics/twilight/agent/gen/twilight/agent/machine/v1"
)

func newServiceStore(t *testing.T) *postgres.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "postgres:16-alpine",
			ExposedPorts: []string{"5432/tcp"},
			Env:          map[string]string{"POSTGRES_USER": "test", "POSTGRES_PASSWORD": "test", "POSTGRES_DB": "agent"},
			WaitingFor:   wait.ForLog("database system is ready to accept connections").WithOccurrence(2),
		},
		Started: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "5432")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(ctx, fmt.Sprintf("postgres://test:test@%s:%s/agent?sslmode=disable", host, port.Port()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	store := postgres.New(pool)
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestAnswerWaitWakesMachineAndQueryAPI(t *testing.T) {
	ctx := context.Background()
	store := newServiceStore(t)
	advanced := make(chan string, 2)
	worker := machine.NewMachine(2, func(_ context.Context, sessionID string) error {
		advanced <- sessionID
		return nil
	})
	service := NewService(store, worker)
	runCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	go func() { _ = worker.Run(runCtx) }()
	if _, err := service.StartSession(ctx, &machinev1.StartSessionRequest{SessionId: "s1", RequestId: "start-s1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := service.SubmitCommand(ctx, &machinev1.SubmitCommandRequest{SessionId: "s1", CommandId: "c1", TurnId: "t1", Generation: 1, Text: "choose environment"}); err != nil {
		t.Fatal(err)
	}
	key := storepkg.CommandKey{SessionID: "s1", CommandID: "c1", TurnID: "t1", Generation: 1}
	if _, err := service.AskUser(ctx, &machinev1.AskUserRequest{SessionId: key.SessionID, TurnId: key.TurnID, WaitId: "w1", CommandId: key.CommandID, Generation: key.Generation, RequestPayload: []byte(`{"question":"environment"}`)}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-advanced:
		t.Fatal("AskUser triggered an unexpected wake")
	default:
	}
	pending, err := service.ListPendingWaits(ctx, &machinev1.ListPendingWaitsRequest{SessionId: "s1", Limit: 10})
	if err != nil || len(pending.Waits) != 1 || pending.Waits[0].WaitId != "w1" || pending.Waits[0].Status != commonv1.WaitStatus_WAIT_STATUS_PENDING {
		t.Fatalf("pending waits = %+v, %v", pending, err)
	}
	server := httptest.NewServer(NewHandler(service, service))
	defer server.Close()
	answerClient := connect.NewClient[machinev1.AnswerWaitRequest, commonv1.WaitReceipt](server.Client(), server.URL+"/"+commandServiceName+"/AnswerWait", connect.WithProtoJSON())
	answer, err := answerClient.CallUnary(ctx, connect.NewRequest(&machinev1.AnswerWaitRequest{SessionId: "s1", TurnId: "t1", WaitId: "w1", CommandId: "c1", Generation: 1, ResponsePayload: []byte("staging")}))
	if err != nil {
		t.Fatal(err)
	}
	if answer.Msg.Status != commonv1.WaitStatus_WAIT_STATUS_ANSWERED {
		t.Fatalf("answer status = %v", answer.Msg.Status)
	}
	select {
	case sessionID := <-advanced:
		if sessionID != "s1" {
			t.Fatalf("advanced session = %q", sessionID)
		}
	case <-time.After(time.Second):
		t.Fatal("AnswerWait did not wake the machine")
	}
	getClient := connect.NewClient[machinev1.GetWaitRequest, commonv1.WaitReceipt](server.Client(), server.URL+"/"+queryServiceName+"/GetWait", connect.WithProtoJSON())
	stored, err := getClient.CallUnary(ctx, connect.NewRequest(&machinev1.GetWaitRequest{SessionId: "s1", WaitId: "w1"}))
	if err != nil {
		t.Fatal(err)
	}
	if stored.Msg.Status != commonv1.WaitStatus_WAIT_STATUS_ANSWERED || string(stored.Msg.ResponsePayload) != "staging" || stored.Msg.ResolvedAtUnixMilli == 0 {
		t.Fatalf("stored wait = %+v", stored.Msg)
	}
	for {
		applied, err := store.ProjectNext(ctx, "s1")
		if err != nil {
			t.Fatal(err)
		}
		if !applied {
			break
		}
	}
	projected, err := service.GetCommandStatus(ctx, &machinev1.GetCommandStatusRequest{SessionId: "s1", CommandId: "c1"})
	if err != nil || projected.ApprovalStatus != commonv1.ApprovalStatus_APPROVAL_STATUS_ANSWERED {
		t.Fatalf("projected command = %+v, %v", projected, err)
	}
}
