.PHONY: check lint type-check test unit integration secret-scan compose-config

check: lint type-check test secret-scan

lint: compose-config
	@bash -n tests/scaffold_test.sh scripts/secret_scan.sh
	@test -z "$$(gofmt -l cmd internal)"
	@golangci-lint run ./...

type-check: compose-config
	@go vet ./...

test: unit integration

unit:
	@bash tests/scaffold_test.sh
	@go test ./...

integration:
	@go test -tags=integration ./internal/kafka -run TestProducerPublishesKnownEventToKafka -count=1

secret-scan:
	@bash scripts/secret_scan.sh

compose-config:
	@docker compose --env-file .env.example -f deploy/docker-compose.yml config --quiet
