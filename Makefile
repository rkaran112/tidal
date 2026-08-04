# tidal — targets are thin wrappers over uv + docker compose.
# On Windows, run these under Git Bash or use the equivalent commands directly.

UV ?= uv
COMPOSE ?= docker compose

.PHONY: up down logs migrate smoke test lint typecheck check clean

up: ## start infra (Redpanda + Postgres) and wait for health
	$(COMPOSE) up -d --wait redpanda db

down: ## stop everything and drop volumes
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f

migrate: ## apply Alembic migrations against the running db
	$(UV) run alembic upgrade head

smoke: ## Phase 0 done-check: produce and consume one message end to end
	$(UV) run python -m tidal.smoke

SESSIONS ?= 200
chaos: ## Phase 6: fault harness — SESSIONS sessions of kill/pause/replay, then verify
	$(UV) run python chaos/runner.py --sessions $(SESSIONS)

negative-control: ## Phase 6: show the broken (offsets-out-of-txn) sink double-counts
	$(UV) run python chaos/runner.py --negative-control

bench: ## Phase 7: throughput + end-to-end lag, sweeping batch size and consumer count
	$(UV) run python bench/run_bench.py

mart: ## Phase 8: analytical rollups via DuckDB attached to Postgres
	$(UV) run python -m tidal.mart

observe: ## Phase 8: render watermark-skew + amendment-rate panels to observability/
	$(UV) run python bench/observe.py

test:
	$(UV) run pytest

lint:
	$(UV) run ruff check .

typecheck:
	$(UV) run mypy tidal

check: lint typecheck test ## everything CI runs

clean:
	$(COMPOSE) down -v
	rm -f ground_truth.jsonl
