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
