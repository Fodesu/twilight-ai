package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/felinics/twilight/agent/config"
	"github.com/felinics/twilight/agent/localtls"
	"github.com/felinics/twilight/agent/server/connectrpc"
	"github.com/felinics/twilight/agent/server/localapp"
)

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	action, args := daemonAction(os.Args[1:])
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
	flag.CommandLine.Parse(args)
	if action != daemonForeground {
		if err := manageDaemon(action, *configPath); err != nil {
			slog.Error("manage daemon", "error", err)
			os.Exit(1)
		}
		return
	}
	if flag.NArg() != 0 {
		slog.Error("unexpected arguments", "arguments", flag.Args())
		os.Exit(1)
	}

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
		if err := preserveDefaultSessions(c.DataDir); err != nil {
			slog.Error("locate existing sessions", "error", err)
			os.Exit(1)
		}
	}
	if err := c.Validate(); err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	var tlsFiles localtls.Files
	if c.TLS.Enabled {
		tlsFiles, err = localtls.Ensure(*configPath)
		if err != nil {
			slog.Error("prepare local TLS", "error", err)
			os.Exit(1)
		}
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
	for _, server := range c.MCPServers {
		options.MCPServers = append(options.MCPServers, localapp.MCPServer{Name: server.Name, Command: server.Command, Args: server.Args, Env: server.Env})
	}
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
	server := &http.Server{
		Handler:           connectrpc.NewHandler(app.Methods()),
		ErrorLog:          slog.NewLogLogger(slog.Default().Handler(), slog.LevelError),
		ReadHeaderTimeout: 5 * time.Second,
		TLSConfig:         &tls.Config{MinVersion: tls.VersionTLS12},
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	control, err := openDaemonControl(*configPath, cancel)
	if err != nil {
		app.Close()
		slog.Error("open daemon control", "error", err)
		os.Exit(1)
	}
	defer control.Close()
	defer app.Close()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	scheme := "http"
	if c.TLS.Enabled {
		scheme = "https"
	}
	slog.Info("agent server listening", "address", listener.Addr().String(), "scheme", scheme)
	var serveErr error
	if c.TLS.Enabled {
		serveErr = server.ServeTLS(listener, tlsFiles.Certificate, tlsFiles.PrivateKey)
	} else {
		serveErr = server.Serve(listener)
	}
	if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		slog.Error("serve", "error", serveErr)
		os.Exit(1)
	}
}
