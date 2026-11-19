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
	"strings"
	"syscall"
	"time"

	"github.com/felinics/twilight/agent/config"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/agent/server/localapp"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	defaultConfig, err := config.DefaultPath()
	if err != nil {
		slog.Error("find configuration directory", "error", err)
		os.Exit(1)
	}
	configPath := flag.String("config", defaultConfig, "shared agent JSON configuration")
	flag.String("listen", "127.0.0.1:7337", "local Connect RPC listener")
	flag.String("data-dir", defaultDataDir(), "local agent data directory")
	flag.String("workspace", ".", "coding workspace")
	flag.Int("context-window", 128000, "provider context window in tokens")
	flag.Parse()

	changed := map[string]bool{}
	overrides := map[string]string{}
	flag.Visit(func(f *flag.Flag) {
		changed[f.Name] = true
		overrides[strings.ReplaceAll(f.Name, "-", "_")] = f.Value.String()
	})
	c, err := config.Load(*configPath, changed["config"] || os.Getenv("TWILIGHT_AGENT_CONFIG") != "")
	if err != nil {
		slog.Error("load configuration", "error", err)
		os.Exit(1)
	}
	if err := c.Resolve(overrides); err != nil {
		slog.Error("resolve configuration", "error", err)
		os.Exit(1)
	}
	if c.DataDir == "" {
		c.DataDir = defaultDataDir()
	}
	if err := c.Validate(); err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	key, err := c.APIKey(*configPath)
	if err != nil {
		slog.Error("load credentials", "error", err)
		os.Exit(1)
	}
	model, err := localapp.ProviderFromConfig(c, key)
	if err != nil {
		slog.Error("configure provider", "error", err)
		os.Exit(1)
	}
	options := localapp.Options{Workspace: c.Workspace, ContextWindow: c.ContextWindow}
	if model != nil {
		options.Model = model
		options.ProviderCacheID = localapp.ProviderCacheIdentity(c, key)
		options.ModelID = c.Provider + "/" + c.BaseURL + "/" + model.ID
	}
	listener, err := net.Listen("tcp", c.Listen)
	if err != nil {
		slog.Error("listen", "error", err)
		os.Exit(1)
	}
	defer listener.Close()
	app, err := localapp.OpenWithOptions(c.DataDir, options)
	if err != nil {
		slog.Error("open local agent", "error", err)
		os.Exit(1)
	}
	defer app.Close()
	server := &http.Server{
		Handler:           connectrpc.NewHandler(app.Methods()),
		ErrorLog:          slog.NewLogLogger(slog.Default().Handler(), slog.LevelError),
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
	config, err := os.UserConfigDir()
	if err != nil {
		return filepath.Join(".", ".twilight-agent")
	}
	return filepath.Join(config, "twilight", "agent")
}
