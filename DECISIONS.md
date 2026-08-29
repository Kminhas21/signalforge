# SignalForge Decisions

## 2026-08-29: franz-go is the planned Kafka client

Use `github.com/twmb/franz-go` when the Go services are introduced. It is the client
pinned by the specification and provides a modern API, strong performance, and clear
consumer-group controls that fit SignalForge's at-least-once processing model. No Go
dependency is added in this scaffold because service implementation begins in a later
build step.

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
