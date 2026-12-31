package store

import (
	"reflect"
	"strings"
	"testing"
	"time"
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

func TestAnalyticsQueriesUseWindowKeyAndDeterministicOrdering(t *testing.T) {
	window := time.Date(2024, 1, 2, 3, 0, 0, 0, time.UTC)
	for name, query := range map[string]string{
		"counts":   analyticsEventCountsQuery,
		"trending": analyticsTrendingQuery,
	} {
		t.Run(name, func(t *testing.T) {
			if !strings.Contains(query, "WHERE window_start = $1") {
				t.Fatalf("query lacks window key: %s", query)
			}
			if name == "counts" && !strings.Contains(query, "ORDER BY event_type ASC") {
				t.Fatalf("counts ordering missing: %s", query)
			}
			if name == "trending" && !strings.Contains(query, "ORDER BY score DESC, repo ASC") {
				t.Fatalf("trending ordering missing: %s", query)
			}
		})
	}
	if window.IsZero() {
		t.Fatal("fixture window must be non-zero")
	}
}

func TestListEventsQueryShape(t *testing.T) {
	tests := []struct {
		name   string
		filter EventFilter
		where  []string
		args   []any
	}{
		{name: "limit only", filter: EventFilter{Limit: 50}, args: []any{50}},
		{name: "all filters", filter: EventFilter{Type: "PushEvent", Repo: "acme/widget", Limit: 200}, where: []string{"event_type = $1", "repo = $2"}, args: []any{"PushEvent", "acme/widget", 200}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			query, args := listEventsQuery(tt.filter)
			for _, clause := range tt.where {
				if !strings.Contains(query, clause) {
					t.Errorf("query %q missing %q", query, clause)
				}
			}
			if !strings.Contains(query, "ORDER BY ingested_at DESC, id DESC") || !strings.Contains(query, "LIMIT $") {
				t.Errorf("query lacks deterministic ordering or limit: %q", query)
			}
			if !reflect.DeepEqual(args, tt.args) {
				t.Fatalf("args = %#v, want %#v", args, tt.args)
			}
		})
	}
}

func TestUpsertStatementUsesEventIDConflict(t *testing.T) {
	if !strings.Contains(upsertEventSQL, "ON CONFLICT (id) DO UPDATE") {
		t.Fatalf("upsertEventSQL does not upsert by event id: %s", upsertEventSQL)
	}
}
