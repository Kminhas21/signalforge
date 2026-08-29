# Architecture

## Transactional enrichment path

The step 3 path is sequential: the `enricher` Kafka consumer group reads
`events.raw`, decodes the shared `RawEvent`, calls the exact §6.2 `LLMClient`
boundary, validates its output, upserts Postgres, and only then commits the offset.
At-least-once replay is safe because `events.id` is the natural primary key and the
write uses `ON CONFLICT (id) DO UPDATE`.

Kafka fetches may contain several records. The adapter retains the batch and hands
records to the service one at a time so every offset follows its successful database
write. SIGTERM and SIGINT cancel polling; the Kafka client and database pool then
close normally.

Schema creation is idempotent at worker startup. The `events` table retains the exact
Kafka value as JSONB alongside normalized and enrichment columns, with indexes on
`event_type` and `repo`. Analytics tables are not created in this step.

The command currently selects a deterministic static `LLMClient`. A live provider
adapter and operational retry policy are deferred; every test injects fixed output.

## Read-only REST API

The step 4 API is a thin HTTP layer over the transactional `events` table. Handler
dependencies are interfaces, so deterministic fakes cover validation, filter and
limit propagation, not-found behavior, dependency failures, and readiness without
network services. The Postgres store builds parameterized optional filters and orders
by `ingested_at DESC, id DESC`; no enrichment or domain decisions occur in the API.

`/healthz` is process liveness and does not touch dependencies. `/readyz` pings both
the Postgres pool and a franz-go Kafka client, returning unavailable if either fails.
SIGTERM/SIGINT cancellation triggers an HTTP shutdown window so in-flight requests
can drain before database and Kafka clients close.

Analytics endpoints remain §17 step 7. The dashboard, Spark path, OpenTelemetry, and
Prometheus `/metrics` endpoint also remain in their explicitly later steps.
