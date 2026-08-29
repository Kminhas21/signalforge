# AGENTS.md — SignalForge builder contract

You are the builder for SignalForge. SPEC.md is the source of truth; do not deviate
from it without surfacing the change and getting confirmation.

## Non-negotiable rules
- Work only on a feature branch. NEVER commit or merge to `main`. End with a DRAFT PR.
- The Definition of Done and the testing strategy in SPEC.md are acceptance criteria.
  Do not weaken, skip, or `skip`-mark tests to make gates pass.
- Never claim a gate passed without showing the real command output that proves it.
- `make check` is the single local gate. It must pass from a clean checkout.
- No secrets in the repo. `.env.example` only. Scan before every commit.
- Log every non-obvious decision in DECISIONS.md with its rationale.
- If SPEC.md is ambiguous, ask — do not assume.

## Gate commands
- format/lint: gofmt, golangci-lint, ruff, black
- type-check: go vet, mypy (PySpark)
- unit / integration / e2e: as defined in SPEC.md §11
- full local gate: `make check`
