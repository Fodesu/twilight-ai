package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/agent/server/localapp"
)

func main() {
	address := flag.String("listen", "127.0.0.1:7337", "local Connect RPC listener")
	dataDir := flag.String("data-dir", defaultDataDir(), "local agent data directory")
	workspace := flag.String("workspace", ".", "coding workspace")
	contextWindow := flag.Int("context-window", 128000, "provider context window in tokens")
	flag.Parse()

	listener, err := net.Listen("tcp", *address)
	if err != nil {
		slog.Error("listen", "error", err)
		os.Exit(1)
	}
	model, err := localapp.ProviderFromEnv()
	if err != nil {
		slog.Error("configure provider", "error", err)
		os.Exit(1)
	}
	options := localapp.Options{Workspace: *workspace, ContextWindow: *contextWindow}
	if model != nil {
		options.Model = model
		options.ModelID = os.Getenv("TWILIGHT_AGENT_PROVIDER") + "/" + os.Getenv("TWILIGHT_AGENT_BASE_URL") + "/" + model.ID
	}
	app, err := localapp.OpenWithOptions(*dataDir, options)
	if err != nil {
		slog.Error("open local agent", "error", err)
		os.Exit(1)
	}
	defer app.Close()
	server := &http.Server{
		Handler:           connectrpc.NewHandler(app.Methods()),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	slog.Info("agent server listening", "address", listener.Addr().String())
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("serve", "error", err)
		os.Exit(1)
	}
}

func defaultDataDir() string {
	if dir := os.Getenv("TWILIGHT_AGENT_HOME"); dir != "" {
		return dir
	}
	config, err := os.UserConfigDir()
	if err != nil {
		return filepath.Join(".", ".twilight-agent")
	}
	return filepath.Join(config, "twilight", "agent")
}
