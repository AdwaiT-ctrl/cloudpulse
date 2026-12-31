SHELL := /bin/sh
EXEC = docker compose run --rm --no-deps -T pipeline
CLI = $(EXEC) python -m cloudpulse

.PHONY: up down seed run check test lint dbt test-replay benchmark status
up:
	docker compose build pipeline minio
	docker compose up -d --no-build --wait --wait-timeout 180 redpanda minio api dashboard
down:
	docker compose down
seed run benchmark:
	$(CLI) $@
test-replay:
	$(CLI) replay
test:
	$(EXEC) pytest -q -p no:cacheprovider
lint:
	$(EXEC) ruff check src tests
	$(EXEC) ruff format --check src tests
dbt:
	$(CLI) dbt
check: lint test dbt
status:
	docker compose ps
