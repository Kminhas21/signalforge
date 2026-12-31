package ingester

import (
	"fmt"
	"os"
	"strings"
	"time"
)

type Config struct {
	Source       string
	GitHubURL    string
	FixturePath  string
	PollInterval time.Duration
	Brokers      []string
	Topic        string
}

func ConfigFromEnv() (Config, error) {
	cfg := Config{
		Source:      envOr("SIGNALFORGE_SOURCE", "github"),
		GitHubURL:   envOr("SIGNALFORGE_GITHUB_URL", "https://api.github.com/events"),
		FixturePath: os.Getenv("SIGNALFORGE_FIXTURE_PATH"),
		Brokers:     strings.Split(envOr("SIGNALFORGE_KAFKA_BROKERS", "localhost:29092"), ","),
		Topic:       envOr("SIGNALFORGE_KAFKA_TOPIC", "events.raw"),
	}
	var err error
	cfg.PollInterval, err = time.ParseDuration(envOr("SIGNALFORGE_POLL_INTERVAL", "60s"))
	if err != nil || cfg.PollInterval <= 0 {
		return Config{}, fmt.Errorf("SIGNALFORGE_POLL_INTERVAL must be a positive duration")
	}
	if cfg.Source != "github" && cfg.Source != "fixture" {
		return Config{}, fmt.Errorf("unsupported SIGNALFORGE_SOURCE %q", cfg.Source)
	}
	if cfg.Source == "fixture" && cfg.FixturePath == "" {
		return Config{}, fmt.Errorf("SIGNALFORGE_FIXTURE_PATH is required for fixture source")
	}
	return cfg, nil
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}
