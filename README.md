# SignalForge

SignalForge is a local real-time event pipeline. The current implementation covers
`SPEC.md` §17 steps 2–4: a Go ingester publishes normalized GitHub events to Kafka.
A Go enricher consumes them as group `enricher`, enriches them, and idempotently
upserts the event and raw JSON into Postgres. A read-only Go REST API serves those
events. Dashboard, Spark, and a live LLM provider are intentionally deferred.

## Prerequisites

- Docker with Compose v2
- GNU Make
- Bash and Python 3 (used by the scaffold checks)
- Go 1.22+
- `golangci-lint` 1.62.2+

## Start infrastructure

```sh
cp .env.example .env
# Replace every placeholder in .env with local development values.
docker compose --env-file .env -f deploy/docker-compose.yml up -d
docker compose --env-file .env -f deploy/docker-compose.yml ps
```

Kafka is available to host clients at `localhost:29092`; Postgres is available at
`localhost:5432`. Only Kafka and Postgres exist at this build stage.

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

## Run and query the API

With Kafka and Postgres running and `SIGNALFORGE_POSTGRES_URL` set, start the API:

```sh
go run ./cmd/api
```

It listens on `:8080` by default; override this with `SIGNALFORGE_API_ADDR`. Kafka
readiness uses `SIGNALFORGE_KAFKA_BROKERS`, defaulting to `localhost:29092`. The
process drains in-flight HTTP requests on SIGTERM/SIGINT.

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

## Validate the implementation

```sh
make check
```

The gate runs Compose validation, Go formatting and linting, `go vet`, deterministic
unit and schema-contract tests, real Kafka and Kafka→enricher→Postgres testcontainers
integration tests, scaffold checks, and the secret scan. Docker must be running. No
test calls live GitHub or an LLM; external behavior uses deterministic fixtures and
mocks.

## Cleanup

```sh
docker compose --env-file .env -f deploy/docker-compose.yml down -v
```

## Current limitations

There is no provider-backed LLM adapter, dashboard, Spark analytics, analytics API,
Prometheus endpoint, OpenTelemetry instrumentation, authentication, schema registry,
or exactly-once delivery. The enricher command uses a
deterministic static client; tests inject fixed mocks. Delivery is at-least-once and
relies on the event-ID upsert for replay safety. A poison record, enrichment error,
database error, or commit error stops the worker for operator restart; retry and
dead-letter policy belong to a later step. GitHub's public API is rate-limited.
