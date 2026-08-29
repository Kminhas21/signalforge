.PHONY: check lint type-check test secret-scan compose-config

check: lint type-check test secret-scan

lint: compose-config
	@bash -n tests/scaffold_test.sh scripts/secret_scan.sh

type-check: compose-config

test:
	@bash tests/scaffold_test.sh

secret-scan:
	@bash scripts/secret_scan.sh

compose-config:
	@docker compose --env-file .env.example -f deploy/docker-compose.yml config --quiet
