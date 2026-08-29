#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
compose=(docker compose --project-name signalforge-e2e --env-file "$repo_root/.env.example" -f "$repo_root/deploy/docker-compose.yml")

cleanup() {
  status=$?
  if (( status != 0 )); then
    "${compose[@]}" ps >&2 || true
    "${compose[@]}" logs --no-color >&2 || true
  fi
  "${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT INT TERM

"${compose[@]}" down --volumes --remove-orphans >/dev/null 2>&1 || true
POSTGRES_DB=signalforge POSTGRES_USER=signalforge POSTGRES_PASSWORD="${SIGNALFORGE_E2E_DB_PASSWORD:-fixture-password}" \
SIGNALFORGE_SOURCE=fixture SIGNALFORGE_FIXTURE_PATH=/fixtures/e2e-event.json \
  "${compose[@]}" up --build --detach --wait --wait-timeout 180

docker run --rm --init --ipc=host --network host \
  --volume "$repo_root:/work:ro" --workdir /work \
  --env SIGNALFORGE_E2E_URL=http://127.0.0.1:8080 \
  mcr.microsoft.com/playwright:v1.62.1-noble \
  npx playwright test --reporter=line --output=/tmp/signalforge-playwright-results
