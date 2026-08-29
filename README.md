# SignalForge

SignalForge is a local real-time event pipeline. The current implementation covers
`SPEC.md` §17 steps 2–3: a Go ingester publishes normalized GitHub events to Kafka.
A Go enricher consumes them as group `enricher`, enriches them, and idempotently
upserts the event and raw JSON into Postgres. API, dashboard, Spark, and a live LLM
provider are intentionally deferred.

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

There is no provider-backed LLM adapter, REST API, dashboard, Spark analytics,
authentication, schema registry, or exactly-once delivery. The command uses a
deterministic static client; tests inject fixed mocks. Delivery is at-least-once and
relies on the event-ID upsert for replay safety. A poison record, enrichment error,
database error, or commit error stops the worker for operator restart; retry and
dead-letter policy belong to a later step. GitHub's public API is rate-limited.
