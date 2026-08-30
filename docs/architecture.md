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

## Dashboard and full-stack runtime

The API owns an exact `GET /` route rendered with Go `html/template`; existing REST
routes retain their §8 paths and JSON shapes. Vanilla JavaScript polls
`GET /events?limit=50`, builds cards with DOM `textContent`, and exposes stable test
IDs. This is both the operator UI and the real Playwright target—there is no mock
server or separate demo page.

One multi-stage Dockerfile produces separate non-root ingester, enricher, and API
images. Compose runs Kafka 3.7.1 in KRaft mode and Postgres 16.4. Kafka health
idempotently creates and describes `events.raw`; dependencies use health conditions,
and API health calls `/readyz`. Startup and tests contain no arbitrary sleeps.

GitHub remains the default source. The narrow `fixture` adapter reads one normalized
JSON event and emits it once, allowing demos and e2e to avoid GitHub and an LLM. The
blocking e2e creates an isolated Compose project, waits for all services, and uses
pinned Chromium to assert the known ID and summary before automatic cleanup.

## Structured Streaming analytics path

PySpark 3.5.3 independently consumes `events.raw` as group `analytics`. JSON
`ingested_at` is parsed as event time before an explicit 10-minute watermark is
applied. One stream expands every event into event-type and repository-score metrics,
then forms five-minute tumbling windows before the sink. This is a stateful
Structured Streaming aggregation across microbatches, not a window computed inside
`foreachBatch`. The transaction upserts those cumulative metrics and refreshes top-N
from the internal `analytics_repo_scores` materialization; repository ties are ordered
by name.

The stream uses a `foreachBatch` boundary so deterministic static-DataFrame tests can
exercise the transformations and the sink can issue PostgreSQL JDBC transactions.
Both §7 analytics tables, plus the internal repository-score materialization, are
created idempotently and written with `ON CONFLICT` upserts. A persistent Compose
checkpoint provides replay recovery. The integration test runs the production query
twice from the same checkpoint with more records for an earlier event-time window and
asserts cumulative Postgres analytics; its readiness comes from connection probes
rather than arbitrary sleeps.

Spark, Scala, the Kafka connector, and JDBC versions are pinned together in the
analytics image.

## Analytics API and dashboard panel

The Go API reads the Spark-owned tables without calculating or altering aggregates.
`GET /analytics/counts` requires one exact UTC five-minute `window_start` key and
returns rows ordered by `event_type ASC`; `GET /analytics/trending` uses the same key
and returns `score DESC, repo ASC`. The strict `YYYY-MM-DDTHH:MM:00Z` query format
rejects offsets, fractional seconds, non-aligned timestamps, and repeated or missing
parameters, so a request selects one unambiguous Spark window.

The server-rendered dashboard keeps the live feed and analytics panel separate. After
each feed refresh, browser JavaScript floors the newest visible event's `ingested_at`
to the same UTC five-minute boundary and polls both analytics API routes. Thus the
Playwright flow observes the real Spark/Postgres result for the synthetic event,
without a frontend mock or a wall-clock-derived window.

## OpenTelemetry tracing

The small `internal/telemetry` package owns opt-in provider construction and shutdown.
`SIGNALFORGE_OTEL_ENABLED` defaults to false; enabled local development uses a stdout
exporter, while deterministic tests inject an in-memory exporter. Ingester spans source
fetch and publish, the Kafka producer injects W3C `traceparent`, and the enricher
extracts it before starting Kafka consume, LLM enrich, persistence, and commit spans.
Thus the transactional path is one trace without requiring a collector. Spark traces
the bounded or continuous job lifecycle as one `spark.job` span. The API also creates
server request spans. The structured logging handler appends trace and correlation IDs
when a span is present in context.

Prometheus metrics intentionally remain Tier 2 work under §14; no metrics endpoint or
metrics client is introduced in this tracing-only change.
