#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

required_files=(
  .env.example
  .github/workflows/ci.yml
  DECISIONS.md
  Makefile
  README.md
  deploy/docker-compose.yml
  deploy/Dockerfile
)

required_dirs=(
  analytics/tests
  cmd/api
  cmd/enricher
  cmd/ingester
  internal/api
  internal/enrich
  internal/kafka
  internal/source
  internal/store
  internal/telemetry
  web/e2e
)

for path in "${required_files[@]}"; do
  [[ -f "$path" ]] || { echo "missing required file: $path" >&2; exit 1; }
done

for path in "${required_dirs[@]}"; do
  [[ -d "$path" ]] || { echo "missing required directory: $path" >&2; exit 1; }
done

compose_json=$(docker compose --env-file .env.example -f deploy/docker-compose.yml config --format json)
python3 - "$compose_json" <<'PY'
import json
import sys

config = json.loads(sys.argv[1])
services = config["services"]
assert set(services) == {"kafka", "postgres", "ingester", "enricher", "api", "analytics"}, services.keys()
assert services["postgres"]["image"].startswith("postgres:16"), services["postgres"]["image"]
assert "healthcheck" in services["postgres"]
assert "healthcheck" in services["kafka"]

kafka = services["kafka"]
assert "kafka" in kafka["image"].lower(), kafka["image"]
environment = kafka["environment"]
assert environment["KAFKA_PROCESS_ROLES"] == "broker,controller"
assert environment["KAFKA_CONTROLLER_QUORUM_VOTERS"]
assert "zookeeper" not in services

for name in ("ingester", "enricher", "api"):
    service = services[name]
    assert service["build"]["dockerfile"] == "deploy/Dockerfile", service["build"]
    assert "healthcheck" in service, name

assert services["ingester"]["depends_on"]["kafka"]["condition"] == "service_healthy"
assert services["enricher"]["depends_on"]["kafka"]["condition"] == "service_healthy"
assert services["enricher"]["depends_on"]["postgres"]["condition"] == "service_healthy"
assert services["api"]["depends_on"]["kafka"]["condition"] == "service_healthy"
assert services["api"]["depends_on"]["postgres"]["condition"] == "service_healthy"
analytics = services["analytics"]
assert analytics["build"]["dockerfile"] == "deploy/analytics.Dockerfile"
assert analytics["environment"]["SIGNALFORGE_KAFKA_GROUP"] == "analytics"
assert analytics["depends_on"]["kafka"]["condition"] == "service_healthy"
assert analytics["depends_on"]["postgres"]["condition"] == "service_healthy"
PY

grep -Eq '^check:' Makefile
grep -Eq '^test:' Makefile
grep -Eq '^lint:' Makefile
grep -Eq '^type-check:' Makefile
grep -Eq '^secret-scan:' Makefile
grep -Fq 'make check' .github/workflows/ci.yml

if grep -Ev '^[[:space:]]*(#|$)' .env.example | grep -Ev '^[A-Z][A-Z0-9_]*=(change-me|placeholder|)$' >/dev/null; then
  echo ".env.example contains a non-placeholder value" >&2
  exit 1
fi

echo "scaffold tests passed"
