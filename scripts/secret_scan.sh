#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

mapfile -d '' files < <(git ls-files --cached --others --exclude-standard -z)
if ((${#files[@]} == 0)); then
  echo "secret scan passed (no files)"
  exit 0
fi

patterns=(
  '-----BEGIN (RSA |EC |OPENSSH |DSA )?PRIVATE KEY-----'
  'AKIA[0-9A-Z]{16}'
  'gh[pousr]_[A-Za-z0-9]{36,}'
  'sk-[A-Za-z0-9]{20,}'
  '(password|passwd|secret|api[_-]?key|access[_-]?token)[[:space:]]*[:=][[:space:]]*[^[:space:]]{8,}'
)

failed=0
for pattern in "${patterns[@]}"; do
  matches=""
  if matches=$(grep -IEn -e "$pattern" -- "${files[@]}"); then
    :
  else
    status=$?
    if ((status != 1)); then
      echo "secret scan could not inspect repository files" >&2
      exit "$status"
    fi
  fi
  [[ -z "$matches" ]] && continue
  while IFS= read -r match; do
    [[ "$match" == .env.example:* ]] && continue
    [[ "$match" == scripts/secret_scan.sh:* ]] && continue
    [[ "$match" == *'${'* ]] && continue
    echo "possible secret: $match" >&2
    failed=1
  done <<<"$matches"
done

if ((failed)); then
  echo "secret scan failed" >&2
  exit 1
fi

echo "secret scan passed"
