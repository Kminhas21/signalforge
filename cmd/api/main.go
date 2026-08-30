package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/signalforge/signalforge/internal/api"
	"github.com/signalforge/signalforge/internal/store"
	"github.com/signalforge/signalforge/internal/telemetry"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
)

type config struct {
	address     string
	brokers     []string
	postgresURL string
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func loadConfig() (config, error) {
	postgresURL := os.Getenv("SIGNALFORGE_POSTGRES_URL")
	if postgresURL == "" {
		return config{}, fmt.Errorf("SIGNALFORGE_POSTGRES_URL is required")
	}
	return config{
		address:     envOr("SIGNALFORGE_API_ADDR", ":8080"),
		brokers:     strings.Split(envOr("SIGNALFORGE_KAFKA_BROKERS", "localhost:29092"), ","),
		postgresURL: postgresURL,
	}, nil
}

type kafkaChecker struct{ client *kgo.Client }

func (k kafkaChecker) Ping(ctx context.Context) error { return k.client.Ping(ctx) }

type httpServer interface {
	ListenAndServe() error
	Shutdown(context.Context) error
}

func serve(ctx context.Context, server httpServer) error {
	result := make(chan error, 1)
	go func() { result <- server.ListenAndServe() }()
	select {
	case err := <-result:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shut down API: %w", err)
		}
		return nil
	}
}

func run(ctx context.Context, cfg config) error {
	db, err := store.Open(ctx, cfg.postgresURL)
	if err != nil {
		return err
	}
	defer db.Close()
	kafkaClient, err := kgo.NewClient(kgo.SeedBrokers(cfg.brokers...))
	if err != nil {
		return fmt.Errorf("configure Kafka: %w", err)
	}
	defer kafkaClient.Close()
	server := &http.Server{
		Addr: cfg.address, Handler: otelhttp.NewHandler(api.NewHandler(db, kafkaChecker{client: kafkaClient}), "api.request"),
		ReadHeaderTimeout: 5 * time.Second,
	}
	return serve(ctx, server)
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	telemetryConfig, err := telemetry.ConfigFromEnv("signalforge-api")
	if err != nil {
		logger.Error("invalid telemetry configuration", "error", err)
		return
	}
	runtime, err := telemetry.NewRuntime(telemetryConfig, nil)
	if err != nil {
		logger.Error("configure telemetry", "error", err)
		return
	}
	defer func() {
		if err := runtime.Shutdown(context.Background()); err != nil {
			logger.Error("shut down telemetry", "error", err)
		}
	}()
	otel.SetTracerProvider(runtime.TracerProvider)
	logger = slog.New(telemetry.TraceHandler(slog.NewJSONHandler(os.Stdout, nil)))
	cfg, err := loadConfig()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil {
		logger.Error("API stopped", "error", err)
	}
}
