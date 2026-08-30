package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/signalforge/signalforge/internal/ingester"
	sfkafka "github.com/signalforge/signalforge/internal/kafka"
	"github.com/signalforge/signalforge/internal/source"
	"github.com/signalforge/signalforge/internal/telemetry"
	"go.opentelemetry.io/otel"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	telemetryConfig, err := telemetry.ConfigFromEnv("signalforge-ingester")
	if err != nil {
		logger.Error("invalid telemetry configuration", "error", err)
		os.Exit(1)
	}
	runtime, err := telemetry.NewRuntime(telemetryConfig, nil)
	if err != nil {
		logger.Error("configure telemetry", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := runtime.Shutdown(context.Background()); err != nil {
			logger.Error("shut down telemetry", "error", err)
		}
	}()
	otel.SetTracerProvider(runtime.TracerProvider)
	logger = slog.New(telemetry.TraceHandler(slog.NewJSONHandler(os.Stdout, nil)))
	cfg, err := ingester.ConfigFromEnv()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}
	var eventSource source.EventSource
	if cfg.Source == "fixture" {
		eventSource = source.NewFixtureSource(cfg.FixturePath)
	} else {
		eventSource = source.NewGitHubEventsSource(&http.Client{Timeout: 15 * time.Second}, cfg.GitHubURL, cfg.PollInterval)
	}
	producer, err := sfkafka.NewProducer(cfg.Brokers)
	if err != nil {
		logger.Error("create producer", "error", err)
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, eventSource, producer); err != nil {
		logger.Error("ingester stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, cfg ingester.Config, src source.EventSource, publisher ingester.Publisher) error {
	defer publisher.Close()
	pollInterval := func() time.Duration { return cfg.PollInterval }
	if dynamic, ok := src.(interface{ PollInterval() time.Duration }); ok {
		pollInterval = dynamic.PollInterval
	}
	return ingester.New(src, publisher, cfg.Topic, time.Now).Run(ctx, pollInterval)
}
