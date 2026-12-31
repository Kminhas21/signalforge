.PHONY: check lint type-check test unit integration e2e secret-scan compose-config python-image python-lint python-type-check python-unit python-integration

SPARK_CONNECTOR_PACKAGES := org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4
SPARK_MAVEN_REPOSITORY := https://maven-central.storage-download.googleapis.com/maven2
SPARK_SUBMIT_ARGS := --repositories $(SPARK_MAVEN_REPOSITORY) --packages $(SPARK_CONNECTOR_PACKAGES) pyspark-shell

check: lint type-check test e2e secret-scan

lint: compose-config
	@bash -n tests/scaffold_test.sh tests/e2e.sh scripts/secret_scan.sh
	@test -z "$$(gofmt -l cmd internal)"
	@golangci-lint run ./...
	@$(MAKE) python-lint

type-check: compose-config
	@go vet ./...
	@$(MAKE) python-type-check

test: unit integration

unit:
	@bash tests/scaffold_test.sh
	@go test ./... -count=1
	@$(MAKE) python-unit

integration:
	@go test -tags=integration ./internal/kafka ./internal/enricher -count=1
	@$(MAKE) python-integration

e2e:
	@npm ci
	@bash tests/e2e.sh

secret-scan:
	@bash scripts/secret_scan.sh

compose-config:
	@docker compose --env-file .env.example -f deploy/docker-compose.yml config --quiet

python-image:
	@docker build -f deploy/analytics.Dockerfile -t signalforge-analytics-test:3.5.3 .

python-lint: python-image
	@docker run --rm --entrypoint sh signalforge-analytics-test:3.5.3 -c 'ruff check --cache-dir /tmp/ruff-cache analytics && black --check analytics'

python-type-check: python-image
	@docker run --rm --entrypoint mypy signalforge-analytics-test:3.5.3 --cache-dir /tmp/mypy-cache analytics

python-unit: python-image
	@docker run --rm --entrypoint python3 signalforge-analytics-test:3.5.3 -m pytest -p no:cacheprovider -m 'not integration' -q

python-integration: python-image
	@docker run --rm --network host \
		-u 0 \
		-v /var/run/docker.sock:/var/run/docker.sock \
		-e "PYSPARK_SUBMIT_ARGS=$(SPARK_SUBMIT_ARGS)" \
		--entrypoint python3 signalforge-analytics-test:3.5.3 \
		-m pytest -p no:cacheprovider -m integration -q
