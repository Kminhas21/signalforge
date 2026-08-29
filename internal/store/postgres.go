package store

import (
	"context"
	"fmt"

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

func (p *Postgres) Close() { p.pool.Close() }
