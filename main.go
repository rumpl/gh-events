package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rumpl/gh-events/github/mcpserver"
	"github.com/rumpl/gh-events/github/monitor"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	var level slog.LevelVar
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: &level}))
	err := run(ctx, logger, &level)
	stop()
	if err != nil {
		logger.Error("gh-events exited with error", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger, logLevelVar *slog.LevelVar) error {
	stdio := flag.Bool("stdio", envBoolOrDefault("GH_EVENTS_STDIO", false), "serve MCP over stdio instead of Streamable HTTP")
	addr := flag.String("addr", envOrDefault("GH_EVENTS_ADDR", "127.0.0.1:8080"), "HTTP listen address (ignored with -stdio; use 127.0.0.1:0 for an ephemeral port)")
	pollInterval := flag.Duration("poll-interval", envDurationOrDefault("GH_EVENTS_POLL_INTERVAL", 30*time.Second), "minimum interval between polls of the same PR")
	requestSpacing := flag.Duration("request-spacing", envDurationOrDefault("GH_EVENTS_REQUEST_SPACING", 1500*time.Millisecond), "minimum global delay between GitHub API requests")
	logLevel := flag.String("log-level", envOrDefault("GH_EVENTS_LOG_LEVEL", "info"), "log level (debug, info, warn, error)")
	flag.Parse()

	level, err := parseLogLevel(*logLevel)
	if err != nil {
		return fmt.Errorf("invalid -log-level: %w", err)
	}
	logLevelVar.Set(level)

	poller := monitor.New(ctx, monitor.Config{
		Logger:          logger,
		MinPollInterval: *pollInterval,
		RequestSpacing:  *requestSpacing,
	})

	if *stdio {
		poller.Start()
		defer poller.Close()
		logger.Info("gh-events MCP server running on stdio", "poll_interval", *pollInterval, "request_spacing", *requestSpacing)
		return mcpserver.ServeStdio(ctx, poller, os.Stdin, os.Stdout)
	}

	srv, err := mcpserver.Listen(*addr, poller)
	if err != nil {
		return err
	}
	if err := srv.Start(); err != nil {
		return err
	}
	poller.Start()

	logger.Info("gh-events MCP server listening", "url", srv.URL(), "poll_interval", *pollInterval, "request_spacing", *requestSpacing)

	select {
	case <-ctx.Done():
		logger.Info("shutting down")
	case err := <-srv.Errors():
		poller.Close()
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = srv.Close(shutdownCtx)
		return err
	}

	poller.Close()
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return srv.Close(shutdownCtx)
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envBoolOrDefault(key string, fallback bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return fallback
}

func envDurationOrDefault(key string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info", "":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("unknown level %q (expected debug, info, warn, error)", raw)
	}
}
