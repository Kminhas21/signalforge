package main

import (
	"testing"
)

func TestLoadConfig(t *testing.T) {
	t.Setenv("SIGNALFORGE_KAFKA_BROKERS", "one:9092,two:9092")
	t.Setenv("SIGNALFORGE_KAFKA_TOPIC", "custom.raw")
	t.Setenv("SIGNALFORGE_KAFKA_GROUP", "custom-enricher")
	t.Setenv("SIGNALFORGE_POSTGRES_URL", "postgres://example")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.brokers) != 2 || cfg.topic != "custom.raw" || cfg.group != "custom-enricher" || cfg.postgresURL != "postgres://example" {
		t.Fatalf("config = %#v", cfg)
	}
}

func TestLoadConfigRequiresPostgresURL(t *testing.T) {
	t.Setenv("SIGNALFORGE_POSTGRES_URL", "")
	if _, err := loadConfig(); err == nil {
		t.Fatal("loadConfig() error = nil, want missing Postgres URL error")
	}
}
