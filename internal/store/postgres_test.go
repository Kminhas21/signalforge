package store

import (
	"strings"
	"testing"
)

func TestSchemaContainsEventsTableAndIndexes(t *testing.T) {
	for _, fragment := range []string{
		"CREATE TABLE IF NOT EXISTS events",
		"id TEXT PRIMARY KEY",
		"raw JSONB NOT NULL",
		"tags TEXT[]",
		"CREATE INDEX IF NOT EXISTS events_event_type_idx ON events (event_type)",
		"CREATE INDEX IF NOT EXISTS events_repo_idx ON events (repo)",
	} {
		if !strings.Contains(Schema, fragment) {
			t.Errorf("Schema missing %q", fragment)
		}
	}
}

func TestUpsertStatementUsesEventIDConflict(t *testing.T) {
	if !strings.Contains(upsertEventSQL, "ON CONFLICT (id) DO UPDATE") {
		t.Fatalf("upsertEventSQL does not upsert by event id: %s", upsertEventSQL)
	}
}
