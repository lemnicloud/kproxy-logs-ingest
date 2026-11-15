package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"angelcloud/kproxy-logs-ingest/internal/activity"
	"angelcloud/kproxy-logs-ingest/internal/config"
	"angelcloud/kproxy-logs-ingest/internal/pipeline"
)

func main() {
	path := flag.String("config", "/usr/local/etc/kproxy-logs-ingest.yaml", "configuration file")
	level := flag.String("log-level", "", "overrides logging.level")
	flag.Parse()
	if flag.NArg() != 0 {
		fmt.Fprintln(os.Stderr, "unexpected arguments")
		os.Exit(2)
	}
	cfg, err := config.Load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if *level != "" {
		cfg.Logging.Level = *level
		if err := cfgValidLevel(cfg.Logging.Level); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	logger := newLogger(cfg.Logging)
	p, err := pipeline.New(cfg, logger)
	if err != nil {
		logger.Error("start", "err", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	var activityErr chan error
	if cfg.Activity.Enabled {
		service, err := activity.Open(cfg.Activity, cfg.Storage.Path)
		if err != nil {
			logger.Error("activity startup failed")
			os.Exit(1)
		}
		defer service.Close()
		activityErr = make(chan error, 1)
		go func() {
			err := service.Run(ctx)
			activityErr <- err
			if err != nil {
				stop()
			}
		}()
	}
	logger.Info("collector started", "source", cfg.Source.Path, "store", cfg.Storage.Path)
	if err := p.Run(ctx); err != nil {
		logger.Error("stopped", "err", err)
		os.Exit(1)
	}
	if activityErr != nil {
		if err := <-activityErr; err != nil {
			logger.Error("activity service stopped")
			os.Exit(1)
		}
	}
	logger.Info("collector stopped")
}

func cfgValidLevel(level string) error {
	switch level {
	case "debug", "info", "warn", "error":
		return nil
	default:
		return fmt.Errorf("log-level must be debug, info, warn, or error")
	}
}

func newLogger(cfg config.Logging) *slog.Logger {
	var level slog.Level
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	opts := &slog.HandlerOptions{Level: level}
	if cfg.Format == "text" {
		return slog.New(slog.NewTextHandler(os.Stderr, opts))
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, opts))
}
