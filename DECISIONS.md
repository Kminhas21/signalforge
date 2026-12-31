# SignalForge Decisions

## 2026-08-29: franz-go is the planned Kafka client

Use pinned `github.com/twmb/franz-go` v1.18.1. It is the client selected by the
specification and provides a modern producer API that fits SignalForge's
at-least-once processing model.

## 2026-08-29: GitHub normalization boundary

Map GitHub's stable top-level `id`, `type`, `repo.name`, and `actor.login` fields to
the normalized contract and retain the complete GitHub `payload` object under
`payload`. This is the smallest deterministic mapping consistent with §7, preserves
source detail for downstream consumers, and avoids coupling the ingester to each
GitHub event subtype.

## 2026-08-29: JSON Schema and tracing scope

Commit a Draft 2020-12 JSON Schema and golden GitHub-derived event fixture, validating
the fixture with a pinned schema validator. Each producer record gets a valid W3C
`traceparent` header generated with cryptographic IDs. Full OpenTelemetry span
creation and context extraction remain §17 step 8 work; step 2 establishes the Kafka
wire contract without pulling observability ahead.

## 2026-08-29: Kafka integration topology

Use testcontainers-go v0.33.0 with `confluentinc/confluent-local:7.6.1` for the
publish/consume integration test. The test creates its topic through Kafka's admin
API, relies on testcontainers readiness checks rather than sleeps, and consumes from
a known starting offset. Compose retains the separately pinned Apache Kafka image;
the wire-level behavior under test is broker-distribution independent.

## 2026-08-29: Kafka runs in KRaft combined mode

The local Kafka container runs one node with both broker and controller roles. KRaft
removes the separate ZooKeeper dependency, keeps the development topology small, and
matches the specification. Combined mode is appropriate for local development, not a
production high-availability deployment.

## 2026-08-29: Infrastructure images and topology

Pin Kafka to `apache/kafka:3.7.1` and Postgres to `postgres:16.4`. Patch-level pins
make local and CI behavior reproducible while staying within the required Kafka KRaft
and Postgres 16 choices. Compose currently contains infrastructure only; application
services belong to later vertical build steps. Kafka exposes port 29092 to the host
and uses 9092 for the future Compose network clients.

## 2026-08-29: Scaffold gate uses repository-owned checks

`make check` validates shell syntax, renders the Compose model, runs structural tests,
and scans repository files for common secret forms. This makes the initial gate useful
without pretending absent Go, Python, or end-to-end suites exist. Later steps must add
their specified linters, type checks, and tests to these same targets.

## 2026-08-29: Sequential database-write/offset-commit boundary

Process fetched Kafka batches one record at a time and retain remaining records in
the consumer adapter. Each record is enriched, validated, and upserted before its
offset is synchronously committed. This makes at-least-once ordering explicit and
avoids losing records returned in one fetch. A failure stops the worker without
committing the affected record.

## 2026-08-29: Event schema ownership and replay behavior

The enricher idempotently creates only the §7 transactional `events` table and its
two stated indexes. It persists original Kafka JSON as JSONB and uses `ON CONFLICT
(id) DO UPDATE`, so replayed IDs converge on one current row. Spark-owned analytics
tables remain outside step 3.

## 2026-08-29: Deterministic development enrichment

Keep the exact §6.2 `LLMClient` as the provider seam and inject fixed clients in all
tests. Until a live provider adapter is scoped, the command uses a deterministic
static client emitting category `other`; this keeps step 3 runnable without secrets.

## 2026-08-29: API response and pagination contract

Mirror all §7 `events` columns in API JSON, including nullable values, and wrap list
results in an `events` object while returning a single event directly. Reject missing
bounds (`limit < 1` or `limit > 200`), malformed values, and repeated limit parameters
with HTTP 400; omission uses 50. This makes the specified maximum explicit rather
than silently changing caller input. List ordering is `ingested_at DESC, id DESC` so
responses are stable when timestamps tie.

## 2026-08-29: API health and shutdown boundaries

Keep `/healthz` dependency-free for liveness and make `/readyz` attempt both the
Postgres and Kafka pings before deciding readiness. The API command uses franz-go's
broker ping and drains HTTP requests for up to ten seconds on SIGTERM/SIGINT. Step 4
does not create analytics or metrics placeholders: `/analytics/*` remains step 7 and
Prometheus `/metrics` remains step 8/Tier 2.

## 2026-08-29: One production dashboard route

Render the dashboard at exact route `GET /` with Go `html/template` and use vanilla
JavaScript to poll the existing `GET /events` contract once per second. Event values
enter nodes through `textContent`. Stable test IDs support Playwright without a mock
page or frontend framework.

## 2026-08-29: Narrow one-shot fixture source

Add `SIGNALFORGE_SOURCE=fixture` plus an explicit fixture path for deterministic demos
and e2e. It emits one normalized event once; GitHub stays the default and the source
interface is unchanged. This avoids external dependencies without bypassing Kafka.

## 2026-08-29: Compose topic readiness and application images

Build all three Go commands as separate non-root targets from one pinned multi-stage
Dockerfile. Kafka health idempotently creates and describes `events.raw`, because a
responding broker alone is not ready for the ingester. Compose dependency conditions
and API `/readyz` replace arbitrary startup sleeps.

## 2026-08-29: Containerized Playwright gate

Pin `@playwright/test` and its official browser image at 1.62.1. The gate drives the
full host Compose stack, asserts visible ID and summary, and removes its named project
and volumes via a shell trap. The image makes clean-checkout browser execution
consistent between local and CI hosts.

## 2026-08-29: Bounded Spark integration execution

Use `trigger(availableNow=True)` in the Spark integration test because it consumes
all offsets present at query start and then terminates without a wall-clock timeout.
Together with fixture-owned `ingested_at` timestamps, this makes window boundaries
and test completion deterministic while still exercising the production Structured
Streaming source and `foreachBatch` sink. No periodic batch or streaming stub is
substituted.

## 2026-08-29: Spark connector and JDBC upsert seam

Pin the runtime to PySpark/Spark 3.5.3 and Scala 2.12, with the exact matching
`org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` artifact. Pin the PostgreSQL JDBC
driver to 42.7.4. `foreachBatch` owns one JDBC transaction containing table creation
and `ON CONFLICT` upserts; this is the explicit sink seam required by the spec and
keeps reprocessing convergent for a bounded input.

Use a 10-minute watermark before five-minute tumbling event-time windows. This
bounds accepted lateness without deriving any test window from wall clock. Rank
repository scores by descending count and ascending repository name so top-N ties
are stable.

## 2026-08-29: Scope Spark connector resolution to streaming execution

The Kafka and PostgreSQL JDBC packages remain exactly pinned for the Compose
analytics service and the real Kafka/Postgres integration target. They are not set
globally in the analytics image: static-DataFrame unit tests start local Spark without
an Ivy dependency download. A unit regression assertion guards that test process from
inheriting `PYSPARK_SUBMIT_ARGS` package resolution, preserving clean-image
reproducibility while retaining production and integration connector coverage.

The runtime command explicitly uses the Maven Central mirror at
`maven-central.storage-download.googleapis.com`. In the clean-gate environment,
the default Maven Central endpoints return HTTP 429 before Ivy can resolve either
pinned artifact; the mirror serves the same immutable Central coordinates. This
repository selection is scoped to Compose analytics and the integration invocation,
not the image or pure unit test process.

## 2026-08-30: Analytics readiness follows completed Spark microbatches

Compose health for analytics requires a marker written by a Spark
`StreamingQueryListener` only after `onQueryProgress`. That callback proves the
query has started and completed a Kafka microbatch; a live Python PID alone could
otherwise report healthy while Ivy resolution or query initialization was still in
progress. The marker is cleared before startup and when the query terminates, so a
stale checkpoint volume cannot satisfy readiness after a failed restart.

## 2026-08-29: One stateful analytics query with transactional top-N materialization

Spark cannot safely fan one Kafka source out to independent count and ranking queries
while retaining the single `analytics` consumer group: shared group membership would
split records, and ranking directly over a streaming aggregation is not a supported
Structured Streaming topology. The job therefore expands each event into event-type
and repository-score metric rows, performs one watermark-bounded five-minute
stateful aggregation before `foreachBatch`, and uses update mode. The JDBC
transaction upserts the resulting cumulative metrics, then refreshes top-N only for
repository windows changed by that microbatch from the auxiliary
`analytics_repo_scores` table. This preserves correct cross-microbatch state and
deterministic top-N results without disguising a per-batch aggregation as streaming.

## 2026-08-29: Exact analytics window query key

Require exactly one `window` query parameter in `YYYY-MM-DDTHH:MM:00Z` form, with a
UTC minute divisible by five. Spark stores five-minute UTC `window_start` values, so
this is a direct, unambiguous table key rather than a range, local-time conversion, or
implicit "latest" query. Counts are ordered by event type; trending rows are ordered
by score descending and repository ascending. The dashboard derives this key from the
latest displayed event's stored `ingested_at`, keeping the historical synthetic e2e
fixture valid and ensuring its panel polls actual API/Postgres data.

## 2026-08-29: Opt-in local OpenTelemetry tracing; metrics remain Tier 2

Use a small injectable telemetry runtime with tracing disabled by default and a stdout
exporter when enabled. This permits local inspection without a collector and lets tests
use deterministic in-memory exporters. Kafka carries the standard W3C `traceparent`
header, preserving the ingester publish span as the remote parent of the enricher
consume span. Spark is traced at the job lifecycle granularity. Prometheus metrics are
explicitly deferred: §14 ranks them Tier 2, while tracing is the remaining Tier 1 scope,
so this change deliberately adds no metrics endpoint or client dependency.
