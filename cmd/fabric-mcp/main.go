package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	mcpserver "github.com/CinarAksoy/Compute-Fabric/integrations/mcp"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "fabric-mcp: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("fabric-mcp", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	configPath := fs.String("config", os.Getenv("FABRIC_MCP_CONFIG"), "Path to owner-managed MCP configuration file (outside repository)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}

	// All diagnostics go exclusively to stderr so stdout remains pure MCP JSON-RPC.
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg, err := mcpserver.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	srv, err := mcpserver.NewServer(cfg, logger)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Info("fabric-mcp server ready", "projects", len(cfg.Projects), "max_concurrent", cfg.Limits.MaxConcurrentRequests)
	if err := srv.RunStdio(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	logger.Info("fabric-mcp server closed cleanly")
	return nil
}
