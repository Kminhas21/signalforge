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
