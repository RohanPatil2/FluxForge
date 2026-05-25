# FluxForge MLOps Pipeline

> High-availability, containerized MLOps platform — Jan 2026 – Mar 2026

[![CI](https://github.com/RohanPatil2/FluxForge/actions/workflows/ci.yml/badge.svg)](https://github.com/RohanPatil2/FluxForge/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-3.11-blue.svg)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688.svg)](https://fastapi.tiangolo.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## Overview

FluxForge is a production-grade, async-native MLOps pipeline platform built with:

- **FastAPI + asyncpg** — fully non-blocking API with single-digit-ms cached reads
- **Apache Airflow (CeleryExecutor)** — DAG-driven ML workload orchestration eliminating all manual deployment toil
- **MLflow** — experiment tracking and model registry
- **DVC** — reproducible data and model versioning
- **PgBouncer** — connection pooling preventing DB exhaustion under load
- **GitHub Actions CI/CD** — automated lint → test → zero-downtime rolling deploy

---

## Architecture

```
                        ┌─────────────────────────────────────────┐
                        │            Docker Compose Stack          │
                        │                                         │
  Client ──► Nginx LB ──► FastAPI (×3 replicas, uvloop/asyncpg)  │
                        │       │              │                  │
                        │   PgBouncer     Redis Cache             │
                        │       │              │                  │
                        │   PostgreSQL    FastAPICache2            │
                        │                                         │
                        │  Airflow Webserver / Scheduler / Worker │
                        │             │                           │
                        │         MLflow Server                   │
                        └─────────────────────────────────────────┘
```

---

## Project Structure

```
FluxForge/
├── app/                          # FastAPI application
│   ├── main.py                   # ASGI app, middleware, Prometheus
│   ├── core/                     # Config (pydantic-settings), logging
│   ├── db/                       # SQLAlchemy 2.0 async models + session
│   ├── schemas/                  # Pydantic v2 request/response schemas
│   ├── services/                 # Business logic (fully async)
│   └── api/v1/endpoints/         # health, models, experiments, pipelines
├── dags/
│   ├── data_ingestion.py         # Nightly ingest → validate → DVC version
│   ├── ml_training_pipeline.py   # Train → MLflow → register → promote
│   └── model_evaluation.py       # PSI drift detection → auto-retrain
├── scripts/
│   ├── entrypoint.sh             # Gunicorn (prod) / uvicorn --reload (dev)
│   └── dvc_*.py                  # DVC pipeline stages
├── docker/
│   ├── api/Dockerfile            # Multi-stage build, non-root user
│   ├── nginx/nginx.conf          # Round-robin LB, graceful retry
│   └── pgbouncer/                # PgBouncer connection pool config
├── .github/workflows/
│   ├── ci.yml                    # Lint → test → Docker build
│   └── deploy.yml                # Push image → rolling deploy → health gate
├── docker-compose.yml            # Full dev stack
├── docker-compose.prod.yml       # Prod overrides: replicas, limits, PgBouncer
├── gunicorn.conf.py              # Tuned Gunicorn + UvicornWorker config
├── dvc.yaml                      # Reproducible ML pipeline stages
└── params.yaml                   # DVC hyperparameters
```

---

## Quick Start

### Prerequisites
- Docker 24+ and Docker Compose v2
- Python 3.11 (for local dev)

### Run locally (Docker)

```bash
cp .env.example .env
make up
```

Services:
| Service | URL |
|---|---|
| FluxForge API | http://localhost:8000/docs |
| Airflow | http://localhost:8080 (admin / admin) |
| MLflow | http://localhost:5000 |

### Run tests (no Docker required)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
pytest tests/ -v --cov=app
```

### DVC pipeline (reproducible ML)

```bash
dvc repro          # ingest → validate → train → evaluate
dvc metrics show   # print eval_metrics.json
```

---

## Key Design Decisions

### 99.5% Uptime
- **3 API replicas** behind Nginx with `start-first` rolling deploys — new replica passes health check before old stops
- `pool_pre_ping=True` on async engine — detects stale DB connections before use
- Tenacity exponential-backoff on all Airflow API calls — recovers from transient network blips

### Zero Blocking I/O
- `asyncpg` replaces `psycopg2` — every DB query is a native coroutine
- `uvloop` (C event loop) auto-detected by uvicorn — ~30% less overhead vs CPython asyncio
- `fastapi-cache2` with Redis — high-frequency model/DAG reads served from cache in <5 ms

### Airflow Orchestration
- **`data_ingestion` DAG** — nightly 02:00 UTC: fetch → validate → DVC version
- **`ml_training_pipeline` DAG** — triggered by API or manually: train → MLflow log → register → auto-promote if accuracy ≥ threshold
- **`model_evaluation` DAG** — every 6 hours: PSI drift detection → auto-trigger retraining if drift > 0.2

### PgBouncer
- Transaction-pool mode: 1000 client connections share 75 actual Postgres connections
- asyncpg configured with `statement_cache_size=0` for PgBouncer compatibility

---

## CI/CD

```
Push to main / PR
       │
       ▼
  ruff lint + format check
       │
       ▼
  pytest (SQLite in-memory, no Docker) + coverage ≥ 70%
       │
       ▼
  Docker build smoke test
       │
       ▼ (main branch only)
  Push image to GHCR
       │
       ▼
  SSH rolling deploy (start-first, 1 replica at a time)
       │
       ▼
  Post-deploy health gate — fails deploy if /health/ready returns degraded
```

---

## API Reference

| Method | Path | Description |
|---|---|---|
| GET | `/api/v1/health` | Liveness probe |
| GET | `/api/v1/health/ready` | Readiness probe (DB + Redis) |
| POST | `/api/v1/models` | Register a model |
| GET | `/api/v1/models` | List models (cached 60s) |
| POST | `/api/v1/models/{id}/promote` | Promote to production |
| POST | `/api/v1/experiments` | Create experiment |
| POST | `/api/v1/experiments/{id}/metrics` | Log metrics |
| POST | `/api/v1/pipelines/trigger` | Trigger Airflow DAG |
| GET | `/api/v1/pipelines/dags` | List available DAGs |
| GET | `/metrics` | Prometheus metrics |

Full interactive docs: `http://localhost:8000/docs`

---

## License

MIT © Rohan Patil
