# SignalForge

SignalForge will be a local real-time event pipeline with Go services, Kafka,
Postgres, PySpark analytics, and a small dashboard. This commit contains only the
repository and infrastructure scaffold from `SPEC.md` §17 step 1; Tier 0 services
are intentionally not implemented yet.

## Prerequisites

- Docker with Compose v2
- GNU Make
- Bash and Python 3 (used by the scaffold checks)

## Start infrastructure

```sh
cp .env.example .env
# Replace every placeholder in .env with local development values.
docker compose --env-file .env -f deploy/docker-compose.yml up -d
docker compose --env-file .env -f deploy/docker-compose.yml ps
```

Kafka is available to host clients at `localhost:29092`; Postgres is available at
`localhost:5432`. Only Kafka and Postgres exist at this build stage.

## Validate the scaffold

```sh
make check
```

The gate validates the Compose model, shell syntax, scaffold contract, and common
secret patterns. Language-specific checks will be added when their source trees gain
executable code.

## Cleanup

```sh
docker compose --env-file .env -f deploy/docker-compose.yml down -v
```

## Planned layout

- `cmd/` and `internal/`: Go ingester, enricher, API, and shared packages
- `analytics/`: PySpark streaming job and tests
- `web/`: dashboard assets and Playwright end-to-end tests
- `deploy/`: local Compose deployment
- `.github/workflows/`: CI gates

Architecture, API shapes, demo instructions, and full operational limitations will be
documented as their corresponding implementation steps are completed.
