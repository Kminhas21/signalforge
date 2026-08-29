.PHONY: check lint type-check test unit integration e2e secret-scan compose-config

check: lint type-check test e2e secret-scan

lint: compose-config
	@bash -n tests/scaffold_test.sh tests/e2e.sh scripts/secret_scan.sh
	@test -z "$$(gofmt -l cmd internal)"
	@golangci-lint run ./...

type-check: compose-config
	@go vet ./...

test: unit integration

unit:
	@bash tests/scaffold_test.sh
	@go test ./... -count=1

integration:
	@go test -tags=integration ./internal/kafka ./internal/enricher -count=1

e2e:
	@npm ci
	@bash tests/e2e.sh

secret-scan:
	@bash scripts/secret_scan.sh

compose-config:
	@docker compose --env-file .env.example -f deploy/docker-compose.yml config --quiet
