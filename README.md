# SignalForge

SignalForge is a local real-time event pipeline. The current implementation covers
`SPEC.md` §17 step 2: a Go ingester polls GitHub's public Events API, normalizes
events, and publishes them to Kafka. Enrichment, storage, API, dashboard, and Spark
are intentionally deferred to later build steps.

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

## Validate the implementation

```sh
make check
```

The gate runs Compose validation, Go formatting and linting, `go vet`, deterministic
unit and schema-contract tests, the real-Kafka testcontainers integration test, the
scaffold checks, and the secret scan. Docker must be running. No test calls live
GitHub; HTTP behavior uses deterministic fixtures.

## Cleanup

```sh
docker compose --env-file .env -f deploy/docker-compose.yml down -v
```

## Current limitations

This step implements ingestion only. There is no enricher, Postgres persistence,
REST API, dashboard, Spark analytics, authentication, schema registry, or
exactly-once delivery. The GitHub public API is rate-limited and the ingester exits
on a fetch or publish error; operational retry policy belongs to a later step.
