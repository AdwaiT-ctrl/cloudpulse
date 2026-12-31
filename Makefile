SHELL := /bin/sh
EXEC = docker compose run --rm --no-deps -T pipeline
CLI = $(EXEC) python -m cloudpulse

.PHONY: up down seed run check test lint dbt smoke test-replay benchmark status
up:
	docker compose build pipeline minio
	docker compose up -d --no-build --wait --wait-timeout 180 redpanda minio api dashboard
down:
	docker compose down
seed run:
	$(CLI) $@
test-replay:
	$(CLI) replay
test:
	$(EXEC) pytest -q -p no:cacheprovider
lint:
	$(EXEC) ruff check src tests scripts
	$(EXEC) ruff format --check src tests scripts
dbt:
	$(CLI) dbt
check: lint test dbt
status:
	docker compose ps
smoke:
	docker compose exec -T dashboard python - < scripts/check_ui.py
benchmark:
	$(CLI) benchmark
	$(EXEC) cat /state/benchmarks.json > docs/benchmarks.json.tmp && mv docs/benchmarks.json.tmp docs/benchmarks.json
	$(EXEC) cat /state/examples.json > docs/incidents.json.tmp && mv docs/incidents.json.tmp docs/incidents.json
	$(EXEC) cat /state/benchmarked.md > README.md.tmp && mv README.md.tmp README.md
