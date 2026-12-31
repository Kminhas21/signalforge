package ingester

import (
	"testing"
	"time"
)

func TestConfigFromEnv(t *testing.T) {
	t.Setenv("SIGNALFORGE_SOURCE", "github")
	t.Setenv("SIGNALFORGE_GITHUB_URL", "http://github.test/events")
	t.Setenv("SIGNALFORGE_POLL_INTERVAL", "17s")
	t.Setenv("SIGNALFORGE_KAFKA_BROKERS", "one:9092,two:9092")
	t.Setenv("SIGNALFORGE_KAFKA_TOPIC", "custom.raw")
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source != "github" || cfg.GitHubURL != "http://github.test/events" || cfg.PollInterval != 17*time.Second || len(cfg.Brokers) != 2 || cfg.Topic != "custom.raw" {
		t.Fatalf("config = %#v", cfg)
	}
}

func TestConfigFromEnvRejectsInvalidPollInterval(t *testing.T) {
	t.Setenv("SIGNALFORGE_POLL_INTERVAL", "soon")
	if _, err := ConfigFromEnv(); err == nil {
		t.Fatal("expected error")
	}
}

func TestConfigFromEnvAcceptsFixtureSource(t *testing.T) {
	t.Setenv("SIGNALFORGE_SOURCE", "fixture")
	t.Setenv("SIGNALFORGE_FIXTURE_PATH", "/fixtures/event.json")
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Source != "fixture" || cfg.FixturePath != "/fixtures/event.json" {
		t.Fatalf("config = %#v", cfg)
	}
}

func TestConfigFromEnvRequiresFixturePath(t *testing.T) {
	t.Setenv("SIGNALFORGE_SOURCE", "fixture")
	t.Setenv("SIGNALFORGE_FIXTURE_PATH", "")
	if _, err := ConfigFromEnv(); err == nil {
		t.Fatal("expected error")
	}
}
