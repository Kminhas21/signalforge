---
project: SignalForge
type: distsys / data-platform / ai-agent
status: selected
primary_tech: [Go, Kafka, Spark, Postgres, Docker]
learning_goals: [kafka-streaming, spark-structured-streaming, testcontainers, playwright-e2e, otel-tracing, llm-enrichment]
est_time_to_mvp: one focused weekend (Tier 0 + Tier 1)
---

# SignalForge — Specification & Build Brief

## 1. Summary

SignalForge is a real-time event ingestion and dual-path processing pipeline. A Go
ingester pulls events from a pluggable source and publishes them to Kafka. Two
independent consumer groups process the same stream: a **transactional path** (a Go
worker that enriches each event with an LLM and stores it in Postgres) and an
**analytical path** (a PySpark Structured Streaming job that computes windowed
aggregations and writes them to Postgres). A Go REST API serves both the enriched
events and the analytics, and a minimal dashboard renders a live feed plus an
analytics panel. The system is fully containerized, fully tested (unit +
integration + end-to-end), instrumented with OpenTelemetry, and gated by CI.

This document is both the human spec and the brief handed to the Hermes agent.
It is written to be executed top-to-bottom by an orchestrator that delegates
implementation to a coding agent (Codex/Claude Code).

## 2. Goals

**Primary (portfolio + learning):** produce demonstrable, interview-defensible reps in
Kafka streaming, Spark Structured Streaming, integration testing with testcontainers,
Playwright end-to-end testing, OpenTelemetry tracing across services, and LLM
enrichment with deterministic tests.

**Secondary (pipeline validation):** serve as the first end-to-end run of the
Hermes → Codex build pipeline, and produce a reusable `mvp-scaffold` skill and a
`quality-gates` skill as byproducts.

**Definition of success:** every item in the Definition of Done (§10) passes from a
clean checkout, verified by a human, not just claimed by the agent.

## 3. Non-goals (deliberate cuts — list these in the PR; they are a positive signal)

gRPC, Kubernetes, cloud deployment, Terraform/IaC, authentication or multi-tenancy,
horizontal scaling, exactly-once semantics (at-least-once is correct and honest for an
MVP), multiple simultaneous ingest sources, a heavy frontend framework, and an Avro
schema registry. Each of these is a candidate follow-up PR (§15).

## 4. Users & usage

Single-operator local tool. The "user" runs `docker compose up`, watches the
dashboard, and queries the API. The secondary audience is an interviewer asking
"walk me through the architecture" — the design optimizes for a clean, explainable
story over feature breadth.

## 5. Architecture

Two paths over one Kafka topic (`events.raw`):

```
                         ┌── consumer group "enricher" ──────────────────┐
                         │   Enricher (Go) → LLMClient → Postgres.events  │  (transactional / OLTP)
Ingester (Go)            │                                                │
  EventSource adapter ──→ Kafka [events.raw] (KRaft mode)                 │
                         │                                                │
                         └── consumer group "analytics" ─────────────────┐
                             Spark Structured Streaming (PySpark)         │  (analytical / OLAP)
                             → windowed aggregation → Postgres.analytics_*│

Postgres ──→ API (Go, REST) ──→ Dashboard (server-rendered + JS; Playwright target)

Cross-cutting: OpenTelemetry traces (context propagated in Kafka headers),
Prometheus metrics, structured JSON logs.
```

The two-consumer-group design is intentional: it teaches genuine Kafka consumer-group
semantics and mirrors the OLTP/OLAP split of a real data platform.

## 6. Components

### 6.1 Ingester (Go)
- **Responsibility:** poll an `EventSource`, normalize payloads, publish to `events.raw`.
- **Key interface (pluggable, mockable):**
  ```go
  type EventSource interface {
      Fetch(ctx context.Context) ([]RawEvent, error)
      Name() string
  }
  ```
- **Default adapter:** `GitHubEventsSource` — polls the public GitHub Events API
  (`https://api.github.com/events`, no auth required for low volume; note the rate
  limit and honor `ETag`/poll interval). High-volume, relatable, zero-credential.
- **Output:** JSON messages to Kafka, keyed by repo name; W3C `traceparent` set in
  Kafka message headers.
- **Config:** poll interval, source selection, Kafka brokers/topic — all via env.

### 6.2 Enricher (Go) — transactional path
- **Responsibility:** consume `events.raw` (group `enricher`), enrich each event via
  `LLMClient`, upsert into `Postgres.events`.
- **Key interface (mockable — this is what makes enrichment tests deterministic):**
  ```go
  type LLMClient interface {
      Enrich(ctx context.Context, e RawEvent) (Enrichment, error)
  }
  ```
- **Enrichment output:** `category` (enum: feature|fix|security|release|other),
  `summary` (<= 200 chars), `tags` ([]string).
- **Delivery:** at-least-once; upsert on a natural key (event id) so replays are
  idempotent. Graceful shutdown; commit offsets after successful DB write.

### 6.3 Analytics (PySpark Structured Streaming) — analytical path
- **Responsibility:** consume `events.raw` (group `analytics`), compute event-time
  windowed aggregations, write to `Postgres.analytics_*`.
- **Aggregations:** counts per `event_type` per 5-minute tumbling window (with a
  watermark to bound state); top-N trending repos per window.
- **Sink:** Postgres via `foreachBatch` (JDBC upsert) — this is the testable seam.
- **Determinism:** all tests use bounded execution (`trigger(availableNow=True)`)
  over a pre-seeded Kafka topic; event time comes from fixtures, never wall clock.
- **Language:** PySpark (chosen for build speed and accessibility over Scala).

### 6.4 API (Go, REST)
- Endpoints in §8. Reads Postgres; no business logic beyond query + shape.

### 6.5 Dashboard (minimal)
- Server-rendered Go `html/template` + vanilla JS (or htmx). Two views: a live event
  feed (polls `/events`) and an analytics panel (polls `/analytics/*`). Deliberately
  minimal — its job is to be a stable, real target for Playwright e2e, not to be a UI
  showcase.

### 6.6 Infrastructure
Kafka (KRaft mode, no Zookeeper), Postgres 16, Spark, all via docker-compose.

## 7. Data model (Postgres)

```sql
-- transactional path
CREATE TABLE events (
  id          TEXT PRIMARY KEY,          -- source event id (idempotency key)
  source      TEXT NOT NULL,             -- e.g. "github"
  event_type  TEXT NOT NULL,
  repo        TEXT,
  actor       TEXT,
  raw         JSONB NOT NULL,
  category    TEXT,                       -- enriched
  summary     TEXT,                       -- enriched
  tags        TEXT[],                     -- enriched
  ingested_at TIMESTAMPTZ NOT NULL,
  enriched_at TIMESTAMPTZ
);
CREATE INDEX ON events (event_type);
CREATE INDEX ON events (repo);

-- analytical path (written by Spark)
CREATE TABLE analytics_event_counts (
  window_start TIMESTAMPTZ NOT NULL,
  window_end   TIMESTAMPTZ NOT NULL,
  event_type   TEXT NOT NULL,
  count        BIGINT NOT NULL,
  PRIMARY KEY (window_start, event_type)
);

CREATE TABLE analytics_trending (
  window_start TIMESTAMPTZ NOT NULL,
  repo         TEXT NOT NULL,
  score        BIGINT NOT NULL,
  PRIMARY KEY (window_start, repo)
);
```

**Kafka message schema (`events.raw`, JSON):**
`{ id, source, event_type, repo, actor, payload, ingested_at }`. A golden example is
committed as a test fixture. (Avro + schema registry is a stretch/follow-up.)

## 8. API surface (REST)

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | liveness |
| GET | `/readyz` | readiness (checks Postgres + Kafka) |
| GET | `/events?type=&repo=&limit=` | list enriched events (filterable) |
| GET | `/events/{id}` | single enriched event |
| GET | `/analytics/counts?window=` | event-type counts for a window |
| GET | `/analytics/trending?window=` | top-N trending repos for a window |
| GET | `/metrics` | Prometheus exposition |

Document request/response JSON shapes in the README. All list endpoints paginate
with `limit` (default 50, max 200).

## 9. Tech stack (pinned choices)

- **Go** 1.22+; Kafka client **franz-go** (`github.com/twmb/franz-go`) — modern, fast,
  good consumer-group ergonomics.
- **Kafka** in **KRaft mode** (no Zookeeper) — Confluent or Bitnami image.
- **Postgres** 16.
- **PySpark** 3.5+; Spark–Kafka connector `spark-sql-kafka-0-10_2.12:<exact-spark-version>`
  (version MUST match Spark + Scala build — pin it explicitly).
- **OpenTelemetry** Go SDK; **Prometheus** client_golang.
- **Testing:** testcontainers-go, testcontainers-python, Playwright (driven through the
  Chrome DevTools MCP), `pyspark.testing` (`assertDataFrameEqual`).
- **Docker** + docker-compose; **GitHub Actions** for CI.
- **Make** as the single task entrypoint (`make check` runs the full local gate).

## 10. Definition of Done (all must pass, verified from a clean checkout)

- [ ] Core feature works from a clean checkout (`git clone` → `docker compose up` → events flow end to end)
- [ ] Container image builds for every service
- [ ] `docker compose up` startup succeeds and reaches a healthy state
- [ ] Formatting and linting pass (`gofmt`/`golangci-lint`; `ruff`/`black` for PySpark)
- [ ] Static type checks pass where supported (`go vet`; `mypy` on PySpark)
- [ ] Unit tests pass
- [ ] At least one integration path passes (testcontainers: ingester→Kafka→enricher→Postgres)
- [ ] At least one end-to-end path passes (Playwright: event → dashboard → visible)
- [ ] README contains setup, usage, demo, limitations, and cleanup
- [ ] Architecture notes explain components and tradeoffs (`docs/architecture.md`)
- [ ] GitHub Actions runs the same critical checks as `make check`
- [ ] No committed secrets or generated credentials (`.env.example` only; secret scan clean)
- [ ] Draft PR lists limitations and follow-up work

## 11. Testing strategy (primary emphasis)

Layered, deterministic, and CI-gated. **A failed gate blocks the PR — it does not
annotate and pass.**

**11.1 Unit**
- Go: `EventSource` adapters (HTTP mocked), enrichment mapping, API handlers
  (`LLMClient` mocked), config parsing.
- PySpark: aggregation/transformation functions tested on **static DataFrames** with
  `assertDataFrameEqual` — no cluster, no Kafka, fast.

**11.2 Integration (testcontainers)**
- Go path: spin **real Kafka + real Postgres**; publish known events; assert the
  enricher consumes and writes the expected rows. Use container readiness waits, never
  `sleep`.
- Spark path: spin **Kafka + Postgres**; pre-seed the topic with fixture events; run
  the streaming job with **`trigger(availableNow=True)`** (processes all available
  data, then stops — deterministic); assert `analytics_*` rows. This bounded-run
  pattern is the correct way to test Structured Streaming; wall-clock/real-time
  streaming in tests is the flakiness trap to avoid.

**11.3 Contract / schema**
- Validate produced Kafka messages against the committed golden JSON schema.

**11.4 End-to-end (Playwright via Chrome DevTools MCP)**
- `docker compose up` the full stack; publish synthetic events; assert the dashboard
  renders an enriched event and an analytics count updates. This gate blocks the PR.

**11.5 LLM determinism**
- Every enrichment test uses a deterministic mock returning fixed classifications.
- Exactly one **live smoke test** hits the real provider, tagged and **excluded** from
  the CI-required set (so CI never depends on a live LLM).

**11.6 Coverage & data**
- Target: unit coverage ≥ 70% on core packages (`ingester`, `enricher`, `api`,
  Spark transforms). Do not chase 100%.
- Test data: real GitHub Event payloads captured once and committed as golden files.

**11.7 CI (GitHub Actions) mirrors local**
- Jobs: lint → type-check → unit → integration (service containers or testcontainers)
  → e2e smoke subset. Same commands as `make check`. One source of truth for "passing."

**11.8 Flakiness controls (non-negotiable)**
- `trigger(availableNow=True)` for all streaming tests; explicit watermarks and
  event-time from fixtures; testcontainers readiness probes; zero `sleep`-based waits;
  fixed random seeds.

## 12. Observability

- **Tracing:** OpenTelemetry; propagate W3C trace context through Kafka message headers
  so a single trace spans ingester → enricher. (Spark path traced at job granularity.)
- **Metrics (Prometheus):** `events_ingested_total`, `events_enriched_total`,
  `enrich_latency_seconds`, `consumer_lag`.
- **Logs:** structured JSON, correlation/trace id on every line.

## 13. Constraints & non-functional requirements

- Local-only; no cloud dependencies beyond the LLM API.
- `docker compose up` cold start under ~2 minutes on a developer laptop.
- **Resource budget:** Kafka + Postgres + Spark is ~6–8 GB RAM. If the host is
  constrained, this is the trigger for the Spark fallback (§14).
- At-least-once delivery; idempotent writes; graceful shutdown on SIGTERM.
- No secrets in the repo; all config via env with a committed `.env.example`.

## 14. Scope tiers & fallback (priority order for the agent)

**Tier 0 — MUST (this is the MVP; nothing ships without it):**
ingester → Kafka → enricher → Postgres → API → dashboard, with unit + integration +
e2e for that core path, compose, CI, README, architecture notes, draft PR. All of §10
must pass for Tier 0 alone.

**Tier 1 — SHOULD:** Spark Structured Streaming analytics path + its tests +
`/analytics/*` endpoints + dashboard analytics panel; OpenTelemetry tracing.

**Tier 2 — NICE:** Prometheus/Grafana wiring, trending algorithm refinement, Kafka
schema validation.

**Fallback rule (explicit instruction to the agent):** if Tier 1 (Spark) cannot be made
green within the time/resource budget, **degrade** — either (a) replace Structured
Streaming with a periodic PySpark **batch** job over `events`, or (b) stub the
analytical path behind a feature flag and move Spark to a follow-up PR. **A fully green
Tier 0 always takes priority over a half-working Tier 1.** Do not leave the repo with
failing gates in the name of more features.

## 15. Follow-up backlog (post-MVP PRs)

gRPC API alongside REST; on-chain/Base ingest adapter (leverages the `EventSource`
interface); Avro + schema registry; transactional-outbox / exactly-once; Kubernetes
manifests; Terraform + cloud deploy; auth; React dashboard; **Spark → Iceberg/Delta
table** (direct bridge to the Databricks/lakehouse lane and to LedgerLake).

## 16. Repository layout

```
signalforge/
├── cmd/
│   ├── ingester/main.go
│   ├── enricher/main.go
│   └── api/main.go
├── internal/
│   ├── source/        # EventSource + GitHub adapter
│   ├── enrich/        # LLMClient + mock + provider adapter
│   ├── store/         # Postgres access
│   ├── kafka/         # producer/consumer helpers
│   ├── api/           # handlers, router
│   └── telemetry/     # otel, metrics, logging
├── analytics/         # PySpark job + tests
│   ├── job.py
│   └── tests/
├── web/               # templates + static + Playwright e2e
│   └── e2e/
├── deploy/
│   └── docker-compose.yml
├── .github/workflows/ci.yml
├── Makefile           # make check == the full local gate
├── .env.example
├── README.md
└── docs/architecture.md
```

## 17. Build sequence (for the agent — build vertically, keep gates green incrementally)

1. Scaffold repo, Makefile, compose skeleton (Kafka KRaft + Postgres), CI stub, README stub.
2. Ingester + Kafka producer; first **integration test** (publish → assert on topic).
3. Enricher + Postgres + `LLMClient` mock; integration test (Kafka → enricher → Postgres).
4. API (REST) + unit tests.
5. Dashboard + first **Playwright e2e** (event → dashboard).  ← Tier 0 complete; verify DoD here.
6. Spark Structured Streaming analytics + its integration test (`availableNow`).  ← Tier 1.
7. `/analytics/*` endpoints + dashboard analytics panel.
8. OpenTelemetry tracing + Prometheus metrics.
9. Finalize CI to mirror `make check`; secret scan.
10. README + architecture notes; open **draft PR** with limitations + follow-ups.

Get a thin end-to-end slice green first (steps 1–5), then add the analytical path.
Never leave the tree with failing gates between steps.
```
