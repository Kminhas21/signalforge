# SignalForge

SignalForge is a local real-time event pipeline. The current implementation completes
Tier 0 and the Tier 1 analytics path (`SPEC.md` §17 step 6): a Go ingester publishes normalized GitHub events to Kafka.
A Go enricher consumes them as group `enricher`, enriches them, and idempotently
upserts the event and raw JSON into Postgres. A Go API serves those events and a
server-rendered dashboard polls the API to display a live enriched-event feed. An
independent PySpark Structured Streaming consumer writes five-minute event-time
counts and top repositories to Postgres.

## Prerequisites

- Docker with Compose v2
- GNU Make
- Bash and Python 3 (used by the scaffold checks)
- Go 1.22+
- `golangci-lint` 1.62.2+
- Node.js 22+ and npm
- About 6–8 GB of Docker memory for Kafka, Postgres, Spark, and browser tests

## Setup and start

```sh
cp .env.example .env
# Replace every placeholder in .env with local development values.
docker compose --env-file .env -f deploy/docker-compose.yml up --build -d --wait
docker compose --env-file .env -f deploy/docker-compose.yml ps
```

Kafka is available to host clients at `localhost:29092`; Postgres is available at
`localhost:5432`; the API and dashboard are at `http://localhost:8080`. Compose starts
application services after dependency health conditions. API health uses `/readyz`,
which checks both Kafka and Postgres.

## Run the ingester

With Kafka running, defaults connect to `localhost:29092`, publish to `events.raw`,
and poll `https://api.github.com/events` every 60 seconds. Override configuration
with `SIGNALFORGE_SOURCE`, `SIGNALFORGE_GITHUB_URL`,
`SIGNALFORGE_POLL_INTERVAL`, `SIGNALFORGE_KAFKA_BROKERS`, and
`SIGNALFORGE_KAFKA_TOPIC`.

```sh
go run ./cmd/ingester
```

The process handles SIGTERM/SIGINT gracefully. GitHub `ETag`, `304 Not Modified`,
and `X-Poll-Interval` responses are honored. Records use the repository as their
Kafka key and include a W3C `traceparent` header.

## Run the enricher

Run the transactional worker in another terminal:

```sh
export SIGNALFORGE_POSTGRES_URL='postgres://YOUR_USER:YOUR_PASSWORD@localhost:5432/YOUR_DB?sslmode=disable'
go run ./cmd/enricher
```

`SIGNALFORGE_POSTGRES_URL` is required. Defaults consume `events.raw` from
`localhost:29092` as group `enricher`. Override
`SIGNALFORGE_KAFKA_BROKERS`, `SIGNALFORGE_KAFKA_TOPIC`,
`SIGNALFORGE_KAFKA_GROUP`, and `SIGNALFORGE_POSTGRES_URL`. The worker creates the `events` schema and indexes,
validates enrichment output, writes each event before committing its Kafka offset,
and handles SIGTERM/SIGINT gracefully.

## Use the API and dashboard

With Kafka and Postgres running and `SIGNALFORGE_POSTGRES_URL` set, start the API:

```sh
go run ./cmd/api
```

It listens on `:8080` by default; override this with `SIGNALFORGE_API_ADDR`. Kafka
readiness uses `SIGNALFORGE_KAFKA_BROKERS`, defaulting to `localhost:29092`. The
process drains in-flight HTTP requests on SIGTERM/SIGINT.

Open `http://localhost:8080/` for the dashboard. Its vanilla JavaScript polls
`GET /events?limit=50` once per second and updates the visible live feed. This is the
same production route exercised by Playwright.

The API returns `Content-Type: application/json` and supports:

- `GET /healthz` → `{"status":"ok"}`.
- `GET /readyz` → `{"status":"ok"}` when Postgres and Kafka both respond, otherwise
  HTTP 503 with `{"status":"unavailable"}`.
- `GET /events?type=&repo=&limit=` → `{"events":[event,...]}`, with exact optional
  `event_type` and `repo` filters. `limit` defaults to 50 and must be from 1 to 200.
- `GET /events/{id}` → one `event`, or HTTP 404 with
  `{"error":"event not found"}`.

An `event` mirrors the §7 table:

```json
{
  "id": "event-1",
  "source": "github",
  "event_type": "PushEvent",
  "repo": "acme/widget",
  "actor": "octocat",
  "raw": {"commits": 1},
  "category": "feature",
  "summary": "Added a widget",
  "tags": ["go", "api"],
  "ingested_at": "2026-08-29T12:00:00Z",
  "enriched_at": "2026-08-29T12:01:00Z"
}
```

Nullable database columns are represented as JSON `null`. Results are newest first,
with event ID as a deterministic tie-breaker. The API only queries and shapes stored
rows; it does not enrich or otherwise apply business logic.

## Run analytics

Compose starts the analytics job after Kafka and Postgres are healthy. It consumes
`events.raw` as Kafka group `analytics`, uses `ingested_at` as event time, applies a
10-minute watermark, and computes five-minute tumbling-window event-type counts and
top-N repositories. `SIGNALFORGE_ANALYTICS_TOP_N` defaults to 10. Checkpoints persist
in the `spark-checkpoints` Compose volume. One stateful stream expands each event
into count and repository-score metrics before the sink; the sink upserts those
metrics and refreshes affected window top-N rows transactionally. Its internal
`analytics_repo_scores` table supports this materialization and is not an API surface.

The image pins Spark/PySpark 3.5.3, Scala 2.12, the exactly matching
`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` connector, and PostgreSQL JDBC
42.7.4. The `foreachBatch` sink creates and idempotently upserts the exact §7
analytics tables.

## Analytics API and dashboard

The dashboard polls the live feed once per second. When an event is visible, it derives
that event's five-minute UTC window from `ingested_at` and polls both analytics routes;
the panel therefore queries the same stored Spark output rather than a mocked browser
response.

`window` is required exactly once on both analytics routes. It must be a UTC,
five-minute window start in this exact RFC 3339 form: `YYYY-MM-DDTHH:MM:00Z`, with the
minute divisible by five. Offsets, fractional seconds, non-aligned values, missing
values, and repeated `window` parameters return HTTP 400. This format maps directly to
the Spark-generated `window_start` key.

- `GET /analytics/counts?window=2024-01-02T03:00:00Z` returns counts in ascending
  `event_type` order:

  ```json
  {"counts":[{"window_start":"2024-01-02T03:00:00Z","window_end":"2024-01-02T03:05:00Z","event_type":"PushEvent","count":1}]}
  ```

- `GET /analytics/trending?window=2024-01-02T03:00:00Z` returns repositories by
  descending score, then ascending repository name:

  ```json
  {"trending":[{"window_start":"2024-01-02T03:00:00Z","repo":"signalforge/e2e","score":1}]}
  ```

## Validate the implementation

## Tracing

Tracing is disabled by default. Set `SIGNALFORGE_OTEL_ENABLED=true` (including when
running Compose) to emit local JSON OpenTelemetry spans to service stdout. The Go
ingester injects W3C `traceparent` into Kafka records and the enricher extracts it, so
source fetch, publish, consume, enrichment, persistence, and commit remain in one
trace. Spark emits one `spark.job` span for each job lifecycle. Structured log entries
made with a traced context include `trace_id` and `correlation_id`.

Prometheus metrics are deliberately deferred to Tier 2 (§14); this change does not add
a `/metrics` endpoint or metrics dependencies.

```sh
make check
```

The gate runs Compose validation, Go and Python formatting/linting (`ruff`, `black`),
`go vet`, strict `mypy`, deterministic unit and schema-contract tests, real Kafka and Kafka→enricher→Postgres testcontainers
integration tests, a real full-Compose Playwright browser path, scaffold checks, and
the secret scan. PySpark unit tests use static DataFrames and
`pyspark.testing.assertDataFrameEqual`; its integration test uses real Kafka and
Postgres testcontainers with `trigger(availableNow=True)`. Docker must be running. E2e starts an isolated Compose project,
waits on health conditions, runs Chromium from a pinned Playwright image, and always
removes its containers and volumes. No required test calls live GitHub or an LLM.

## Deterministic demo

Run the full pipeline with the committed one-shot fixture:

```sh
POSTGRES_DB=signalforge POSTGRES_USER=signalforge POSTGRES_PASSWORD="${SIGNALFORGE_DEMO_DB_PASSWORD:-local-demo}" \
SIGNALFORGE_SOURCE=fixture SIGNALFORGE_FIXTURE_PATH=/fixtures/e2e-event.json \
docker compose --env-file .env.example -f deploy/docker-compose.yml up --build -d --wait
```

Visit `http://localhost:8080/` and look for ID `e2e-event-001` with summary
`GitHub PushEvent event in signalforge/e2e`, then the Analytics panel count
`PushEvent: 1`. GitHub remains the default source when `SIGNALFORGE_SOURCE` is unset.

## Cleanup

```sh
docker compose --env-file .env -f deploy/docker-compose.yml down -v
```

## Current limitations

There is no provider-backed LLM adapter, Prometheus endpoint (metrics are deferred to
Tier 2), authentication, schema registry,
or exactly-once delivery. The dashboard intentionally polls instead of using server
push. The enricher command uses a
deterministic static client; tests inject fixed mocks. Delivery is at-least-once and
relies on the event-ID upsert for replay safety. A poison record, enrichment error,
database error, or commit error stops the worker for operator restart; retry and
dead-letter policy belong to a later step. GitHub's public API is rate-limited.
