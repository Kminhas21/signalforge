package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/signalforge/signalforge/internal/enrich"
	"github.com/signalforge/signalforge/internal/source"
)

const Schema = `
CREATE TABLE IF NOT EXISTS events (
  id TEXT PRIMARY KEY,
  source TEXT NOT NULL,
  event_type TEXT NOT NULL,
  repo TEXT,
  actor TEXT,
  raw JSONB NOT NULL,
  category TEXT,
  summary TEXT,
  tags TEXT[],
  ingested_at TIMESTAMPTZ NOT NULL,
  enriched_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS events_event_type_idx ON events (event_type);
CREATE INDEX IF NOT EXISTS events_repo_idx ON events (repo);
`

const upsertEventSQL = `
INSERT INTO events (id, source, event_type, repo, actor, raw, category, summary, tags, ingested_at, enriched_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, NOW())
ON CONFLICT (id) DO UPDATE SET
  source = EXCLUDED.source,
  event_type = EXCLUDED.event_type,
  repo = EXCLUDED.repo,
  actor = EXCLUDED.actor,
  raw = EXCLUDED.raw,
  category = EXCLUDED.category,
  summary = EXCLUDED.summary,
  tags = EXCLUDED.tags,
  ingested_at = EXCLUDED.ingested_at,
  enriched_at = EXCLUDED.enriched_at`

type Postgres struct{ pool *pgxpool.Pool }

var ErrNotFound = errors.New("event not found")

type Event struct {
	ID         string          `json:"id"`
	Source     string          `json:"source"`
	EventType  string          `json:"event_type"`
	Repo       *string         `json:"repo"`
	Actor      *string         `json:"actor"`
	Raw        json.RawMessage `json:"raw"`
	Category   *string         `json:"category"`
	Summary    *string         `json:"summary"`
	Tags       []string        `json:"tags"`
	IngestedAt time.Time       `json:"ingested_at"`
	EnrichedAt *time.Time      `json:"enriched_at"`
}

type EventFilter struct {
	Type  string
	Repo  string
	Limit int
}

// AnalyticsEventCount is a stored event-type aggregate for one five-minute window.
type AnalyticsEventCount struct {
	WindowStart time.Time `json:"window_start"`
	WindowEnd   time.Time `json:"window_end"`
	EventType   string    `json:"event_type"`
	Count       int64     `json:"count"`
}

// TrendingRepository is a stored repository score for one five-minute window.
type TrendingRepository struct {
	WindowStart time.Time `json:"window_start"`
	Repo        string    `json:"repo"`
	Score       int64     `json:"score"`
}

const eventColumns = `id, source, event_type, repo, actor, raw, category, summary, tags, ingested_at, enriched_at`

const analyticsEventCountsQuery = `SELECT window_start, window_end, event_type, count
FROM analytics_event_counts WHERE window_start = $1 ORDER BY event_type ASC`

const analyticsTrendingQuery = `SELECT window_start, repo, score
FROM analytics_trending WHERE window_start = $1 ORDER BY score DESC, repo ASC`

func Open(ctx context.Context, databaseURL string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("configure Postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to Postgres: %w", err)
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) EnsureSchema(ctx context.Context) error {
	if _, err := p.pool.Exec(ctx, Schema); err != nil {
		return fmt.Errorf("create events schema: %w", err)
	}
	return nil
}

func (p *Postgres) Upsert(ctx context.Context, event source.RawEvent, raw []byte, out enrich.Enrichment) error {
	_, err := p.pool.Exec(ctx, upsertEventSQL, event.ID, event.Source, event.EventType, event.Repo, event.Actor, raw, out.Category, out.Summary, out.Tags, event.IngestedAt)
	if err != nil {
		return fmt.Errorf("upsert event %q: %w", event.ID, err)
	}
	return nil
}

func (p *Postgres) Ping(ctx context.Context) error {
	return p.pool.Ping(ctx)
}

func listEventsQuery(filter EventFilter) (string, []any) {
	conditions := make([]string, 0, 2)
	args := make([]any, 0, 3)
	if filter.Type != "" {
		args = append(args, filter.Type)
		conditions = append(conditions, fmt.Sprintf("event_type = $%d", len(args)))
	}
	if filter.Repo != "" {
		args = append(args, filter.Repo)
		conditions = append(conditions, fmt.Sprintf("repo = $%d", len(args)))
	}
	query := "SELECT " + eventColumns + " FROM events"
	if len(conditions) > 0 {
		query += " WHERE " + strings.Join(conditions, " AND ")
	}
	args = append(args, filter.Limit)
	query += fmt.Sprintf(" ORDER BY ingested_at DESC, id DESC LIMIT $%d", len(args))
	return query, args
}

func (p *Postgres) ListEvents(ctx context.Context, filter EventFilter) ([]Event, error) {
	query, args := listEventsQuery(filter)
	rows, err := p.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	defer rows.Close()
	events := make([]Event, 0)
	for rows.Next() {
		event, err := scanEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list events: %w", err)
	}
	return events, nil
}

func (p *Postgres) GetEvent(ctx context.Context, id string) (Event, error) {
	event, err := scanEvent(p.pool.QueryRow(ctx, "SELECT "+eventColumns+" FROM events WHERE id = $1", id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, ErrNotFound
	}
	if err != nil {
		return Event{}, fmt.Errorf("get event %q: %w", id, err)
	}
	return event, nil
}

func (p *Postgres) ListAnalyticsEventCounts(ctx context.Context, window time.Time) ([]AnalyticsEventCount, error) {
	rows, err := p.pool.Query(ctx, analyticsEventCountsQuery, window)
	if err != nil {
		return nil, fmt.Errorf("list analytics event counts: %w", err)
	}
	defer rows.Close()
	counts := make([]AnalyticsEventCount, 0)
	for rows.Next() {
		var count AnalyticsEventCount
		if err := rows.Scan(&count.WindowStart, &count.WindowEnd, &count.EventType, &count.Count); err != nil {
			return nil, fmt.Errorf("scan analytics event count: %w", err)
		}
		counts = append(counts, count)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list analytics event counts: %w", err)
	}
	return counts, nil
}

func (p *Postgres) ListTrendingRepositories(ctx context.Context, window time.Time) ([]TrendingRepository, error) {
	rows, err := p.pool.Query(ctx, analyticsTrendingQuery, window)
	if err != nil {
		return nil, fmt.Errorf("list trending repositories: %w", err)
	}
	defer rows.Close()
	trending := make([]TrendingRepository, 0)
	for rows.Next() {
		var repository TrendingRepository
		if err := rows.Scan(&repository.WindowStart, &repository.Repo, &repository.Score); err != nil {
			return nil, fmt.Errorf("scan trending repository: %w", err)
		}
		trending = append(trending, repository)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list trending repositories: %w", err)
	}
	return trending, nil
}

type eventScanner interface{ Scan(...any) error }

func scanEvent(row eventScanner) (Event, error) {
	var event Event
	err := row.Scan(&event.ID, &event.Source, &event.EventType, &event.Repo, &event.Actor, &event.Raw, &event.Category, &event.Summary, &event.Tags, &event.IngestedAt, &event.EnrichedAt)
	return event, err
}

func (p *Postgres) Close() { p.pool.Close() }
