.PHONY: up down logs ps build test lint format migrate health clean reset init-airflow

# ── Infrastructure ─────────────────────────────────────────────────────────
up:
	docker compose up -d --build

up-infra:
	docker compose up -d postgres redis

down:
	docker compose down

logs:
	docker compose logs -f

ps:
	docker compose ps

build:
	docker compose build

clean:
	docker compose down -v --remove-orphans

reset: clean up

# ── Database ───────────────────────────────────────────────────────────────
migrate:
	docker compose exec api alembic upgrade head

migrate-create:
	docker compose exec api alembic revision --autogenerate -m "$(msg)"

# ── Airflow ────────────────────────────────────────────────────────────────
init-airflow:
	docker compose exec airflow-webserver airflow db migrate
	docker compose exec airflow-webserver airflow users create \
		--username admin --password admin \
		--firstname Flux --lastname Admin \
		--role Admin --email admin@fluxforge.io

# ── Testing ────────────────────────────────────────────────────────────────
test:
	docker compose exec api pytest tests/ -v --cov=app --cov-report=term-missing

test-unit:
	docker compose exec api pytest tests/unit/ -v

test-integration:
	docker compose exec api pytest tests/integration/ -v

test-local:
	pytest tests/ -v --cov=app --cov-report=term-missing

# ── Linting ────────────────────────────────────────────────────────────────
lint:
	ruff check app/ dags/ tests/

format:
	ruff format app/ dags/ tests/

# ── Health ─────────────────────────────────────────────────────────────────
health:
	@echo "Checking FluxForge API..."
	@curl -sf http://localhost:8000/api/v1/health | python3 -m json.tool
	@echo "\nChecking Airflow..."
	@curl -sf http://localhost:8080/health | python3 -m json.tool

# ── Local dev (no Docker) ──────────────────────────────────────────────────
dev:
	uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
