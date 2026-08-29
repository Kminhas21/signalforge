# Step 3 TDD evidence

Commands ran from the repository root on 2026-08-29. Each implementation increment
records its expected RED followed by GREEN.

## Unit contracts

```text
RED $ go test ./internal/enrich ./internal/store ./internal/enricher ./cmd/enricher
internal/store/postgres_test.go:17:24: undefined: Schema
internal/store/postgres_test.go:24:23: undefined: upsertEventSQL
internal/enrich/enrich_test.go:11:8: undefined: Enrichment
cmd/enricher/main_test.go:14:14: undefined: loadConfig
FAIL

GREEN $ go test ./internal/enrich ./internal/store ./internal/enricher ./cmd/enricher
ok  github.com/signalforge/signalforge/internal/enrich    0.002s
ok  github.com/signalforge/signalforge/internal/store    0.002s
ok  github.com/signalforge/signalforge/internal/enricher 0.023s
ok  github.com/signalforge/signalforge/cmd/enricher      0.002s
```

The required database configuration was also driven independently:

```text
RED $ go test ./cmd/enricher -run TestLoadConfigRequiresPostgresURL -count=1
main_test.go:26: loadConfig() error = nil, want missing Postgres URL error
FAIL

GREEN $ go test ./cmd/enricher -run TestLoadConfigRequiresPostgresURL -count=1
ok  github.com/signalforge/signalforge/cmd/enricher 0.002s
```

The deterministic command client was bounded by the same output contract:

```text
RED $ go test ./internal/enrich -run TestStaticClientAlwaysReturnsValidOutput -count=1
enrich_test.go:39: static enrichment is invalid: enrichment summary exceeds 200 characters
FAIL

GREEN $ go test ./internal/enrich -run TestStaticClientAlwaysReturnsValidOutput -count=1
ok  github.com/signalforge/signalforge/internal/enrich 0.002s
```

## Real Kafka to enricher to Postgres

```text
RED $ go test -tags=integration ./internal/enricher -run TestKafkaToEnricherToPostgres -count=1
FAIL github.com/signalforge/signalforge/internal/enricher [setup failed]
missing go.sum entry for module providing package golang.org/x/mod/semver
FAIL

GREEN $ go test -tags=integration ./internal/enricher -run TestKafkaToEnricherToPostgres -count=1 -v
--- PASS: TestKafkaToEnricherToPostgres (33.30s)
PASS
ok  github.com/signalforge/signalforge/internal/enricher 33.311s
```

## Batched replay and natural-key idempotency

```text
RED $ go test -tags=integration ./internal/enricher -run TestKafkaToEnricherToPostgres -count=1 -v
enricher_integration_test.go:151: context deadline exceeded
--- FAIL: TestKafkaToEnricherToPostgres (15.71s)
FAIL

GREEN $ go test -tags=integration ./internal/enricher -run TestKafkaToEnricherToPostgres -count=1 -v
--- PASS: TestKafkaToEnricherToPostgres (6.14s)
PASS
ok  github.com/signalforge/signalforge/internal/enricher 6.146s
```
