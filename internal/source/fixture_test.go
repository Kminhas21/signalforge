package source

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestFixtureSourcePublishesKnownEventOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "event.json")
	if err := os.WriteFile(path, []byte(`{"id":"e2e-event-001","source":"ignored","event_type":"PushEvent","repo":"signalforge/e2e","actor":"fixture","payload":{"ref":"main"},"ingested_at":"2024-01-02T03:04:05Z"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	src := NewFixtureSource(path)
	events, err := src.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if src.Name() != "fixture" || len(events) != 1 || events[0].ID != "e2e-event-001" || events[0].Repo != "signalforge/e2e" {
		t.Fatalf("source = %q, events = %#v", src.Name(), events)
	}
	again, err := src.Fetch(context.Background())
	if err != nil || len(again) != 0 {
		t.Fatalf("second fetch = %#v, %v; want empty", again, err)
	}
}

func TestFixtureSourceRejectsInvalidFixture(t *testing.T) {
	path := filepath.Join(t.TempDir(), "event.json")
	if err := os.WriteFile(path, []byte(`{"event_type":"PushEvent"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFixtureSource(path).Fetch(context.Background()); err == nil {
		t.Fatal("expected missing ID error")
	}
}
