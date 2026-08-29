package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/signalforge/signalforge/internal/enrich"
	"github.com/signalforge/signalforge/internal/enricher"
	"github.com/signalforge/signalforge/internal/store"
)

type config struct {
	brokers     []string
	topic       string
	group       string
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
		brokers:     strings.Split(envOr("SIGNALFORGE_KAFKA_BROKERS", "localhost:29092"), ","),
		topic:       envOr("SIGNALFORGE_KAFKA_TOPIC", "events.raw"),
		group:       envOr("SIGNALFORGE_KAFKA_GROUP", "enricher"),
		postgresURL: postgresURL,
	}, nil
}

func run(ctx context.Context, cfg config) error {
	db, err := store.Open(ctx, cfg.postgresURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.EnsureSchema(ctx); err != nil {
		return err
	}
	consumer, err := enricher.NewKafkaConsumer(cfg.brokers, cfg.topic, cfg.group)
	if err != nil {
		return err
	}
	defer consumer.Close()
	return enricher.New(consumer, enrich.StaticClient{}, db).Run(ctx)
}

func main() {
	cfg, err := loadConfig()
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
