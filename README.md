<div align="center">

# ⚡ FluxForge MLOps Pipeline

**A production-grade, async-native MLOps platform built for real teams.**  
Train → Track → Deploy → Monitor — all automated, all observable, zero manual toil.

<br/>

[![CI](https://github.com/RohanPatil2/FluxForge/actions/workflows/ci.yml/badge.svg)](https://github.com/RohanPatil2/FluxForge/actions/workflows/ci.yml)
[![Deploy](https://github.com/RohanPatil2/FluxForge/actions/workflows/deploy.yml/badge.svg)](https://github.com/RohanPatil2/FluxForge/actions/workflows/deploy.yml)
[![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![Apache Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![MLflow](https://img.shields.io/badge/MLflow-2.16-0194E2?logo=mlflow&logoColor=white)](https://mlflow.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://www.docker.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-F7D060?logoColor=white)](LICENSE)
[![Code style: ruff](https://img.shields.io/badge/code%20style-ruff-D7FF64?logo=ruff&logoColor=black)](https://github.com/astral-sh/ruff)

<br/>

<img src="https://img.shields.io/badge/99.5%25-Uptime%20Target-brightgreen?style=for-the-badge"/>
<img src="https://img.shields.io/badge/Zero%20Downtime-Rolling%20Deploy-blue?style=for-the-badge"/>
<img src="https://img.shields.io/badge/22%2F22-Tests%20Passing-success?style=for-the-badge"/>

</div>

---

## What is FluxForge?

FluxForge is a **self-hosted MLOps pipeline** that handles the entire machine learning lifecycle in one cohesive, containerized system.

Most ML teams waste hours on three recurring problems:
1. **"Who deployed which model and when?"** — no traceability
2. **"The training job broke in prod, I need to fix it manually"** — manual toil
3. **"The API slowed down under load"** — no performance engineering

FluxForge solves all three:
- Every model version is tracked in a **registry with full metadata**
- Every training run is an **Airflow DAG** — scheduled, retried, and logged automatically
- The API is **fully async** (asyncpg + uvloop), cached (Redis), and load-balanced (Nginx × 3 replicas) so it stays fast under pressure

> Built as an independent project (Jan 2026 – Mar 2026) demonstrating production MLOps engineering on a real-world architecture.

---

## Table of Contents

- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Quick Start](#quick-start)
  - [Prerequisites](#prerequisites)
  - [Docker (recommended)](#option-1-docker-recommended)
  - [Local Development](#option-2-local-development-no-docker)
- [Configuration](#configuration)
- [How It Works](#how-it-works)
  - [FastAPI Backend](#1-fastapi-backend)
  - [Airflow DAGs](#2-airflow-dags)
  - [MLflow Tracking](#3-mlflow-tracking)
  - [DVC Pipeline](#4-dvc-pipeline)
  - [Redis Caching](#5-redis-caching)
  - [PgBouncer](#6-pgbouncer)
- [API Reference](#api-reference)
- [CI/CD Pipeline](#cicd-pipeline)
- [Performance Engineering](#performance-engineering)
- [Running Tests](#running-tests)
- [Deployment to Production](#deployment-to-production)
- [Contributing](#contributing)
- [License](#license)

---

## Architecture

Here is the full system laid out end-to-end. Every box is a Docker container:

```
                              ┌──────────────────────────────────────────────────────────────────┐
                              │                      Docker Compose Network                       │
                              │                                                                    │
  ┌─────────┐   HTTP/443      │  ┌──────────┐    Round-Robin    ┌──────────────────────────────┐  │
  │  Client │ ──────────────► │  │  Nginx   │ ────────────────► │   FastAPI  │  FastAPI  │  FastAPI  │ │
  └─────────┘                 │  │  (LB)    │                   │  Replica 1 │ Replica 2 │ Replica 3 │ │
                              │  └──────────┘                   └──────────────────────────────┘  │
                              │                                           │            │            │
                              │                                    AsyncSession    Redis Cache      │
                              │                                           │            │            │
                              │                                   ┌───────────┐  ┌──────────┐     │
                              │                                   │ PgBouncer │  │  Redis   │     │
                              │                                   │ (Pool)    │  │  7.x     │     │
                              │                                   └─────┬─────┘  └──────────┘     │
                              │                                         │                           │
                              │                                   ┌─────▼──────┐                   │
                              │                                   │ PostgreSQL │                   │
                              │                                   │  (shared)  │                   │
                              │                                   └─────┬──────┘                   │
                              │                                         │                           │
                              │              ┌──────────────────────────┤                           │
                              │              │                          │                           │
                              │   ┌──────────▼───────┐      ┌──────────▼───────┐                  │
                              │   │ Airflow Webserver │      │  MLflow Server   │                  │
                              │   │ Airflow Scheduler │      │  (Tracking UI)   │                  │
                              │   │ Airflow Worker x2 │      └──────────────────┘                  │
                              │   └───────────────────┘                                            │
                              │            │                                                        │
                              │   ┌────────▼──────────────────────────┐                            │
                              │   │           Airflow DAGs             │                            │
                              │   │  data_ingestion (nightly 02:00)   │                            │
                              │   │  ml_training_pipeline (on-demand) │                            │
                              │   │  model_evaluation (every 6h)      │                            │
                              │   └────────────────────────────────────┘                           │
                              │                                                                    │
                              └──────────────────────────────────────────────────────────────────┘
```

**The request flow in plain English:**
1. A client calls the API
2. Nginx picks one of the 3 FastAPI replicas (round-robin)
3. FastAPI checks Redis first — if the response is cached, it returns immediately
4. If not cached, FastAPI queries PostgreSQL **through PgBouncer** (connection pool)
5. PgBouncer multiplexes thousands of app connections into a small pool of real DB connections
6. Results are returned and cached in Redis for the next caller

---

## Tech Stack

Every technology was chosen for a specific reason. Here's the full breakdown:

| Layer | Technology | Why it was chosen |
|---|---|---|
| **API Framework** | FastAPI 0.115 | Async-native, automatic OpenAPI docs, Pydantic validation out of the box |
| **ASGI Server** | Uvicorn + Gunicorn | Gunicorn manages OS processes; Uvicorn handles async I/O within each worker |
| **Event Loop** | uvloop | C-based drop-in replacement for asyncio — ~30% lower latency than Python's default |
| **Database** | PostgreSQL 16 | Battle-tested relational DB; used for both app data and Airflow metadata |
| **DB Driver** | asyncpg | Native async Postgres driver — never blocks the event loop during a DB query |
| **ORM** | SQLAlchemy 2.0 (async) | Industry standard; `AsyncSession` maps perfectly to async request lifecycle |
| **Connection Pool** | PgBouncer 1.23 | Transaction-mode pooling: 1000 app connections share ~25 actual Postgres connections |
| **Cache** | Redis 7 + fastapi-cache2 | In-memory key-value store; cached endpoints respond in <5ms vs ~20ms uncached |
| **Workflow Engine** | Apache Airflow 2.10 | DAG-based scheduler that handles retries, backfill, alerting, and dependency management |
| **Experiment Tracking** | MLflow 2.16 | Logs parameters, metrics, and model artifacts for every training run |
| **Data Versioning** | DVC 3.55 | Versions large datasets and model files in Git without bloating the repository |
| **Containerization** | Docker + Compose | Every service runs in an isolated container; `docker compose up` starts everything |
| **Reverse Proxy** | Nginx 1.27 | Load balances across API replicas; handles SSL termination in production |
| **CI/CD** | GitHub Actions | Runs lint + tests on every PR; deploys to production on merge to main |
| **Observability** | Prometheus + structlog | Metrics endpoint at `/metrics`; structured JSON logs for log aggregation |

---

## Project Structure

```
FluxForge/
│
├── app/                          # The FastAPI application (the main API server)
│   │
│   ├── main.py                   # App factory: creates FastAPI app, registers middleware,
│   │                             # starts cache and DB on boot, exposes Prometheus metrics
│   │
│   ├── core/
│   │   ├── config.py             # All settings loaded from environment variables via
│   │   │                         # pydantic-settings. Zero hardcoded secrets.
│   │   └── logging.py            # Configures structlog for structured JSON output
│   │                             # (readable in dev, parseable by Datadog/Loki in prod)
│   │
│   ├── db/
│   │   ├── base.py               # SQLAlchemy declarative base + shared mixins
│   │   │                         # (UUIDMixin gives every table a UUID primary key,
│   │   │                         #  TimestampMixin adds created_at / updated_at)
│   │   ├── session.py            # The async engine, session factory, and FastAPI
│   │   │                         # get_db() dependency. Also has the sync engine
│   │   │                         # used only by Alembic migrations.
│   │   └── models/
│   │       ├── model_registry.py # DB table for registered ML models
│   │       │                     # (name, version, status, metrics, artifact path)
│   │       ├── experiment.py     # DB table for experiment runs
│   │       │                     # (params, metrics, start/end time, status)
│   │       └── pipeline.py       # DB table for Airflow DAG run records
│   │                             # (dag_id, run_id, status, triggered_by)
│   │
│   ├── schemas/                  # Pydantic models — what the API accepts and returns
│   │   ├── model.py              # ModelCreate, ModelUpdate, ModelResponse
│   │   ├── experiment.py         # ExperimentCreate, MetricsLog, ExperimentResponse
│   │   └── pipeline.py           # PipelineTrigger, PipelineResponse, DAGInfo
│   │
│   ├── services/                 # Business logic layer — all the "what happens" code
│   │   ├── model_service.py      # Create, list, get, update, promote, delete models
│   │   ├── experiment_service.py # Create experiments, log metrics, mark complete/failed
│   │   └── pipeline_service.py   # Trigger Airflow DAGs, sync status, list DAGs
│   │
│   └── api/v1/endpoints/         # HTTP route handlers — thin wrappers around services
│       ├── health.py             # GET /health (liveness) and /health/ready (readiness)
│       ├── models.py             # Full CRUD for model registry + promote endpoint
│       ├── experiments.py        # Experiment lifecycle + metrics logging
│       └── pipelines.py          # Trigger DAGs + list runs + sync status
│
├── dags/                         # Airflow DAG definitions (Python files Airflow reads)
│   │
│   ├── data_ingestion.py         # Runs at 02:00 UTC every night
│   │                             # Steps: fetch raw data → validate schema/quality
│   │                             #        → version with DVC → report to FluxForge API
│   │
│   ├── ml_training_pipeline.py   # Triggered manually or by the API
│   │                             # Steps: load data → feature engineering (StandardScaler)
│   │                             #        → train RandomForest → evaluate metrics
│   │                             #        → log to MLflow → register in FluxForge
│   │                             #        → conditionally promote to production
│   │
│   └── model_evaluation.py       # Runs every 6 hours
│                                 # Steps: load production model → sample recent traffic
│                                 #        → compute PSI drift per feature
│                                 #        → log to MLflow → trigger retraining if drift > 0.2
│
├── docker/
│   ├── api/
│   │   └── Dockerfile            # Multi-stage build: stage 1 compiles wheels,
│   │                             # stage 2 is a lean runtime image with a non-root user
│   ├── nginx/
│   │   └── nginx.conf            # Load balancer config: round-robin across API replicas,
│   │                             # large payload support for ML data, graceful retry
│   └── pgbouncer/
│       ├── pgbouncer.ini         # Connection pool config: transaction mode, 25 server
│       │                         # connections per database, 1000 max client connections
│       └── userlist.txt          # PgBouncer auth credentials (use md5 hash in production)
│
├── scripts/
│   ├── entrypoint.sh             # Docker entrypoint: waits for Postgres, then starts
│   │                             # Gunicorn (prod) or uvicorn --reload (dev)
│   ├── healthcheck.sh            # Checks all services are up (API, Airflow, MLflow)
│   ├── postgres-init.sh          # Creates airflow and mlflow databases on first start
│   ├── dvc_ingest.py             # DVC stage: generate/download raw dataset
│   ├── dvc_validate.py           # DVC stage: schema + quality checks on raw data
│   ├── dvc_train.py              # DVC stage: train model, log to MLflow, save artifact
│   └── dvc_evaluate.py           # DVC stage: score test set, write metrics JSON for DVC
│
├── tests/
│   ├── conftest.py               # Shared async fixtures: spins up a fresh in-memory
│   │                             # SQLite database per test, overrides get_db dependency
│   └── unit/
│       ├── test_health.py        # Tests liveness + readiness probes (mocks Redis)
│       ├── test_models_api.py    # Tests full model registry CRUD + promotion logic
│       └── test_experiments_api.py # Tests experiment lifecycle + metrics merging
│
├── .github/workflows/
│   ├── ci.yml                    # On every push/PR: lint → test → Docker build smoke test
│   └── deploy.yml                # On merge to main: push image to GHCR → rolling deploy
│                                 # → post-deploy health gate (fails if degraded)
│
├── docker-compose.yml            # Full local development stack (all services)
├── docker-compose.prod.yml       # Production overrides: 3 replicas, resource limits,
│                                 # PgBouncer wired in, rolling update strategy
├── gunicorn.conf.py              # Tuned Gunicorn config: 2×CPU workers, UvicornWorker,
│                                 # connection backlog, request lifecycle limits
├── dvc.yaml                      # DVC pipeline definition (stages and dependencies)
├── params.yaml                   # Hyperparameters for the DVC pipeline (edit to re-run)
├── requirements.txt              # Production Python dependencies
├── requirements-dev.txt          # Dev/test extras (pytest, ruff, aiosqlite, etc.)
├── Makefile                      # Shortcut commands (make up, make test, make health)
├── ruff.toml                     # Linting and formatting rules
└── pytest.ini                    # Test configuration (asyncio_mode = auto)
```

---

## Quick Start

### Prerequisites

Make sure you have these installed before anything else:

| Tool | Version | Check | Install |
|---|---|---|---|
| Docker | 24+ | `docker --version` | [docs.docker.com](https://docs.docker.com/get-docker/) |
| Docker Compose | v2+ | `docker compose version` | Included with Docker Desktop |
| Python | 3.11+ | `python3 --version` | [python.org](https://www.python.org/downloads/) |
| Git | Any | `git --version` | [git-scm.com](https://git-scm.com/) |

> **Linux users:** Make sure your user is in the `docker` group:
> ```bash
> sudo usermod -aG docker $USER && newgrp docker
> ```

---

### Option 1: Docker (Recommended)

This starts the entire stack — API, Airflow, MLflow, Postgres, Redis, Nginx, PgBouncer — with one command.

**1. Clone the repository**

```bash
git clone https://github.com/RohanPatil2/FluxForge.git
cd FluxForge
```

**2. Set up environment variables**

```bash
cp .env.example .env
```

Open `.env` and set a strong `SECRET_KEY` (use `openssl rand -hex 32`). Everything else works with the defaults for local development.

**3. Start all services**

```bash
make up
# or: docker compose up -d --build
```

The first run downloads Docker images and builds the API image — this takes ~3 minutes. Subsequent starts take ~20 seconds.

**4. Wait for services to be ready**

```bash
make health
```

You should see all checks pass:

```
FluxForge Health Check
────────────────────────
  [OK]  FluxForge API liveness  (http://localhost:8000/api/v1/health)
  [OK]  FluxForge API readiness (http://localhost:8000/api/v1/health/ready)
  [OK]  Airflow webserver       (http://localhost:8080/health)
  [OK]  MLflow tracking server  (http://localhost:5000/health)
  [OK]  Prometheus metrics      (http://localhost:8000/metrics)
────────────────────────
Passed: 5  Failed: 0
```

**5. Open the dashboards**

| Service | URL | Credentials |
|---|---|---|
| **FluxForge API Docs** | http://localhost:8000/docs | — |
| **Airflow UI** | http://localhost:8080 | admin / admin |
| **MLflow UI** | http://localhost:5000 | — |
| **Prometheus Metrics** | http://localhost:8000/metrics | — |

---

### Option 2: Local Development (No Docker)

If you want to run only the FastAPI app locally and connect to services via Docker:

**1. Start only the infrastructure services**

```bash
make up-infra
# Starts: postgres, redis (but not airflow or mlflow)
```

**2. Create a Python virtual environment**

```bash
python3 -m venv .venv
source .venv/bin/activate          # Linux/macOS
# .venv\Scripts\activate           # Windows
```

**3. Install dependencies**

```bash
pip install -r requirements-dev.txt
```

**4. Set environment variables**

```bash
export DATABASE_URL="postgresql+asyncpg://fluxforge:fluxforge@localhost:5432/fluxforge"
export REDIS_URL="redis://localhost:6379/0"
export APP_ENV="development"
export SECRET_KEY="dev-secret-not-for-production"
```

Or create a local `.env` file and these will be picked up automatically.

**5. Run the API with hot-reload**

```bash
make dev
# or: uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

The API is now live at http://localhost:8000/docs and reloads on every file save.

---

## Configuration

All configuration is done through environment variables. Copy `.env.example` to `.env` and edit it. **Never commit `.env` to Git** — it's in `.gitignore`.

```bash
# ── Application ───────────────────────────────────────────────────────────
APP_ENV=development          # Set to "production" to enable Gunicorn multi-worker mode
DEBUG=false                  # Set to "true" to see SQL queries and verbose logs
SECRET_KEY=change-me         # Used for internal signing. Use: openssl rand -hex 32

# ── Database ──────────────────────────────────────────────────────────────
POSTGRES_USER=fluxforge
POSTGRES_PASSWORD=fluxforge  # Change this in production!
POSTGRES_DB=fluxforge
DATABASE_URL=postgresql+asyncpg://fluxforge:fluxforge@postgres:5432/fluxforge
# In production with PgBouncer, point to pgbouncer:5432 instead of postgres:5432

# ── Redis ─────────────────────────────────────────────────────────────────
REDIS_URL=redis://redis:6379/0

# ── Airflow ───────────────────────────────────────────────────────────────
AIRFLOW_API_URL=http://airflow-webserver:8080
AIRFLOW_API_USER=admin
AIRFLOW_API_PASS=admin

# ── MLflow ────────────────────────────────────────────────────────────────
MLFLOW_TRACKING_URI=http://mlflow:5000

# ── Model Artifacts ───────────────────────────────────────────────────────
MODEL_ARTIFACT_PATH=/app/artifacts   # Where trained models are saved inside containers

# ── Drift Detection ───────────────────────────────────────────────────────
PSI_DRIFT_THRESHOLD=0.2     # PSI score above this triggers automatic retraining
PROMOTION_THRESHOLD=0.80    # Model accuracy must exceed this to auto-promote to production
```

---

## How It Works

### 1. FastAPI Backend

The API is the control plane for the entire platform. It exposes four groups of endpoints:

**Health** — Used by Nginx, Kubernetes, and the CI/CD pipeline to check if the system is alive and ready to serve traffic. The readiness probe checks both the database connection and Redis before returning `ok`.

**Models** — A registry where every trained model is stored with its name, version, framework, accuracy metrics, artifact path, and lifecycle status (`staging → production → archived`). Promoting a model atomically archives the previous production model.

**Experiments** — Each training run is an "experiment". You create it, log metrics as training progresses (`accuracy`, `loss`, `f1`, etc.), and mark it complete or failed. Metrics are merged — you can log in batches and they accumulate.

**Pipelines** — A proxy to Airflow. You POST to `/pipelines/trigger` with a `dag_id` and it fires an Airflow DAG run, creates a local tracking record, and lets you poll for status. This means your application code never needs to know Airflow's internal API.

---

### 2. Airflow DAGs

Airflow is the orchestration brain. It runs three DAGs:

#### `data_ingestion` — Runs nightly at 02:00 UTC

```
create_directories
      │
      ▼
ingest_raw_data          ← Downloads/generates the dataset
      │
      ▼
validate_data            ← Checks: no nulls, binary target, minimum row count
      │                    Fails loudly if quality checks don't pass
      ▼
version_with_dvc         ← Runs `dvc add` on the validated file
      │                    Creates a .dvc pointer file for Git tracking
      ▼
publish_summary          ← POSTs a summary to the FluxForge API
```

#### `ml_training_pipeline` — Triggered on-demand (via API or Airflow UI)

```
load_and_split           ← Loads validated dataset, stratified train/test split
      │
      ▼
feature_engineering      ← StandardScaler normalisation, saves fitted scaler
      │
      ▼
train_model              ← Trains RandomForest, logs params to MLflow
      │
      ▼
evaluate_model           ← Computes accuracy/F1/precision/recall, logs to MLflow
      │                    Fails if accuracy < 0.50 (hard minimum viability check)
      ▼
register_model           ← Registers in MLflow model registry AND FluxForge API
      │
      ▼
should_promote?          ← Branch: accuracy ≥ threshold?
    /       \
   YES       NO
   │          │
promote    skip_promotion
(production)  (logs reason)
```

#### `model_evaluation` — Runs every 6 hours

```
load_production_model    ─┐
                          ├──► compute_drift  ← PSI per feature vs training baseline
sample_recent_data       ─┘
                          └──► score_sample   ← Runs model on recent traffic sample
                                    │
                               log_to_mlflow  ← Stores drift metrics for trending
                                    │
                               alert_if_drift ← If max PSI > 0.2, auto-triggers
                                                 ml_training_pipeline DAG
```

> **What is PSI?** Population Stability Index measures how much a feature's distribution has shifted since training. PSI < 0.1 means stable; PSI > 0.2 means the data has changed significantly and the model should be retrained.

---

### 3. MLflow Tracking

Every training run logs to MLflow automatically. You can browse all experiments at http://localhost:5000.

What gets logged per run:
- **Parameters** — `n_estimators`, `max_depth`, `random_state`, etc.
- **Metrics** — `accuracy`, `f1`, `precision`, `recall`, `train_accuracy`
- **Artifacts** — the serialized model file and fitted scaler
- **Model registry** — the model is registered under `fluxforge-classifier` with a version number

To compare two runs in the UI: select them both → click **Compare**. MLflow shows a side-by-side parameter and metric diff.

---

### 4. DVC Pipeline

DVC (Data Version Control) makes ML experiments reproducible. Every data file and model artifact is tracked by a hash — if inputs haven't changed, stages are skipped.

```bash
# Run the entire pipeline from scratch
dvc repro

# Only the changed stages run on subsequent calls
dvc repro   # skips unchanged stages

# See metrics from the last run
dvc metrics show

# Compare current run to previous
dvc metrics diff
```

The pipeline stages are defined in `dvc.yaml` and the hyperparameters are in `params.yaml`. To run an experiment with different settings:

```bash
# Edit params.yaml (e.g. change n_estimators to 200)
dvc repro        # only the train and evaluate stages re-run
dvc metrics diff # compare new vs old metrics
```

---

### 5. Redis Caching

Two endpoints are cached in Redis to eliminate redundant database queries:

| Endpoint | Cache TTL | Why this TTL |
|---|---|---|
| `GET /api/v1/models` | 60 seconds | Model lists change infrequently; 60s staleness is acceptable |
| `GET /api/v1/models/{id}` | 30 seconds | Single model status might change after a promotion |

The cache uses `fastapi-cache2` with automatic key generation based on the URL and query parameters. If Redis is unavailable (during startup or a Redis restart), the cache silently falls back to an in-process in-memory backend — the API never fails because of a missing cache.

To clear the cache manually (e.g. right after a model promotion):
```bash
docker compose exec redis redis-cli FLUSHDB
```

---

### 6. PgBouncer

Without connection pooling, every FastAPI request holds an open Postgres connection for its entire duration. Under load (say, 500 concurrent requests), Postgres hits its `max_connections` limit and starts rejecting connections.

PgBouncer sits between the app and Postgres:

```
500 app connections ──► PgBouncer ──► 25 real Postgres connections
                        (transaction mode)
```

In **transaction pool mode**, a Postgres connection is only held for the duration of a single transaction — typically a few milliseconds. Between transactions it returns to the pool. This means 500 app connections comfortably share 25 real connections.

**One important caveat:** Transaction mode doesn't support server-side prepared statements. The asyncpg driver is configured with `statement_cache_size=0` to disable them — without this you'd get cryptic `prepared statement X does not exist` errors.

---

## API Reference

Interactive docs available at http://localhost:8000/docs (Swagger UI) and http://localhost:8000/redoc (ReDoc).

### Health

```http
GET /api/v1/health
```
Returns `{"status": "ok"}` immediately. Used by load balancers to check if the process is alive.

```http
GET /api/v1/health/ready
```
Checks database and Redis connectivity before responding. Returns `{"status": "ok"}` or `{"status": "degraded", "checks": {...}}`. Nginx and CI/CD pipeline poll this before routing traffic.

---

### Models

```http
POST /api/v1/models
Content-Type: application/json

{
  "name": "fraud-classifier",
  "version": "2.1.0",
  "framework": "sklearn",
  "description": "XGBoost fraud detection model",
  "metrics": {"accuracy": 0.974, "f1": 0.961},
  "parameters": {"n_estimators": 200, "max_depth": 8},
  "tags": {"team": "risk", "dataset": "transactions-v3"}
}
```

```http
GET  /api/v1/models                         # List all models (cached 60s)
GET  /api/v1/models?status=production       # Filter by status
GET  /api/v1/models?name=fraud              # Filter by name substring
GET  /api/v1/models/{id}                    # Get one model (cached 30s)
PATCH /api/v1/models/{id}                   # Update metadata or status
POST /api/v1/models/{id}/promote            # Promote to production
DELETE /api/v1/models/{id}                  # Hard delete
```

Model statuses: `staging` → `production` → `archived`

---

### Experiments

```http
POST /api/v1/experiments
{
  "name": "xgboost-hyperparam-sweep-v3",
  "params": {"learning_rate": 0.05, "max_depth": 6},
  "tags": {"objective": "binary:logistic"}
}

# Log metrics as training progresses
POST /api/v1/experiments/{id}/metrics
{"metrics": {"accuracy": 0.94, "auc": 0.97}}

# Mark complete
POST /api/v1/experiments/{id}/complete

# Or mark failed
POST /api/v1/experiments/{id}/fail
```

```http
GET /api/v1/experiments                     # List all
GET /api/v1/experiments?status=completed    # Filter by status
GET /api/v1/experiments/{id}                # Get one
```

---

### Pipelines

```http
# Trigger a DAG run
POST /api/v1/pipelines/trigger
{
  "dag_id": "ml_training_pipeline",
  "conf": {"dataset_version": "v3", "target_metric": "f1"},
  "triggered_by": "api-user",
  "notes": "Triggered after new dataset v3 was validated"
}

GET /api/v1/pipelines                       # List all runs
GET /api/v1/pipelines?dag_id=data_ingestion # Filter by DAG
GET /api/v1/pipelines/{id}                  # Get run + sync status from Airflow
GET /api/v1/pipelines/dags                  # List all available Airflow DAGs
```

---

## CI/CD Pipeline

Every push runs the CI pipeline. Every merge to `main` triggers a production deploy.

### Continuous Integration (`.github/workflows/ci.yml`)

```
Push or PR
    │
    ├── Job: lint
    │       ruff check app/ dags/ tests/
    │       ruff format --check app/ dags/ tests/
    │
    └── Job: test  (needs: lint)
            │
            ├── Spins up postgres:16 and redis:7 as GitHub Actions services
            ├── pip install -r requirements-dev.txt
            ├── pytest tests/ --cov=app --cov-fail-under=70
            └── Uploads coverage report to Codecov
                    │
                    └── Job: build  (needs: test)
                            docker buildx build -f docker/api/Dockerfile .
                            Smoke test: container starts without crashing
```

### Continuous Deployment (`.github/workflows/deploy.yml`)

Runs only on push to `main` or a version tag (`v1.2.3`):

```
Build + push image to GHCR
    │
    └── SSH into production host
            │
            ├── docker compose pull api
            ├── Scale to 4 replicas (temporarily)   ← add new replicas first
            ├── Sleep 15s (new replicas warm up)
            ├── Scale back to 3 replicas             ← old replicas are removed
            └── Prune old images
                    │
                    └── Health gate: curl /api/v1/health and /api/v1/health/ready
                            PASS → deploy complete
                            FAIL → job fails, Slack/PagerDuty alert fires
```

This is a **rolling deploy** with `start-first` order. The new version is running and healthy before the old version is stopped. Users experience zero downtime.

---

## Performance Engineering

Here's exactly how FluxForge achieves its latency and uptime targets:

### No blocking I/O
Every database query uses `asyncpg` — a native async Postgres driver that never blocks Python's event loop. Compare this to `psycopg2` which blocks the entire thread (and therefore the entire worker) waiting for Postgres.

### uvloop
Uvicorn automatically detects and uses `uvloop` (a C-based event loop) instead of Python's default asyncio event loop. This reduces overhead on IO-bound operations by ~30%.

### Gunicorn worker math
```python
# gunicorn.conf.py
workers = max(2, cpu_count * 2)
worker_class = "uvicorn.workers.UvicornWorker"
```
On a 4-core machine: 8 workers. Each worker is a separate OS process running its own async event loop. Each event loop can handle thousands of concurrent connections. Total concurrent capacity: tens of thousands of requests.

### Redis cache hit rate
Without caching:
- `GET /api/v1/models` = 1 network roundtrip + DB query + result serialization ≈ 15-25ms

With caching:
- Cache hit = Redis lookup + deserialization ≈ 1-3ms  (**10× faster**)
- Cache miss = same as uncached, but result is stored for next caller

### PgBouncer prevents connection exhaustion
Under a load test with 500 concurrent users, PostgreSQL would receive 500 connection attempts. With `max_connections=100` (default), 400 would be rejected. PgBouncer multiplexes those 500 into 25 real connections — Postgres sees a quiet, manageable load.

### Resource isolation in production
`docker-compose.prod.yml` sets hard limits on every container:

```yaml
airflow-worker:
  deploy:
    resources:
      limits:
        cpus: "2.0"    # Can't take more than 2 CPU cores
        memory: 3G     # Can't OOM-kill the host
```

Airflow workers run the heaviest ML jobs (training can spike to 100% CPU). Without limits, a training job could starve the FastAPI containers, causing timeouts. With limits, the API stays fast even while a model is training in the background.

---

## Running Tests

Tests use an **in-memory SQLite database** via `aiosqlite` — no Docker, no external services needed.

```bash
# Run all tests
pytest tests/ -v

# Run with coverage report
pytest tests/ -v --cov=app --cov-report=term-missing

# Run a specific test file
pytest tests/unit/test_models_api.py -v

# Run a specific test
pytest tests/unit/test_models_api.py::TestModelPromotion::test_promote_to_production -v
```

Expected output:
```
tests/unit/test_experiments_api.py::TestExperimentLifecycle::test_create_experiment PASSED
tests/unit/test_experiments_api.py::TestMetricsLogging::test_log_metrics_merges_correctly PASSED
tests/unit/test_health.py::test_liveness_returns_ok PASSED
tests/unit/test_health.py::test_readiness_with_redis_failure PASSED
tests/unit/test_models_api.py::TestModelPromotion::test_promote_archives_previous_production PASSED
...
22 passed in 0.44s
```

### How the test DB works

Each test gets a brand-new in-memory SQLite database:

```python
# tests/conftest.py (simplified)
@pytest_asyncio.fixture()
async def client():
    engine = create_async_engine("sqlite+aiosqlite:///:memory:", poolclass=StaticPool)
    await conn.run_sync(Base.metadata.create_all)  # fresh schema for this test

    async def override_get_db():
        async with TestSession(engine) as session:
            yield session

    app.dependency_overrides[get_db] = override_get_db  # swap in test DB
    async with AsyncClient(transport=ASGITransport(app=app)) as client:
        yield client
    # engine disposed → in-memory DB destroyed → no state leaks to next test
```

This means tests are:
- **Fast** — no network calls, no disk IO
- **Isolated** — no test can affect another
- **Reproducible** — same result on every machine without any setup

---

## Deployment to Production

### Prerequisites
- A Linux server (Ubuntu 22.04+ recommended)
- Docker and Docker Compose installed on the server
- A domain name pointing to the server (for HTTPS)
- GitHub repository secrets configured (see below)

### Required GitHub Secrets

Go to your repo → **Settings → Secrets and variables → Actions** and add:

| Secret | Description |
|---|---|
| `PROD_HOST` | Your server's IP address or domain |
| `PROD_USER` | SSH username (e.g. `ubuntu`) |
| `PROD_SSH_KEY` | Private SSH key for connecting to the server |
| `POSTGRES_PASSWORD` | Strong password for Postgres in production |

### First-time server setup

```bash
# On your server:
git clone https://github.com/RohanPatil2/FluxForge.git /opt/fluxforge
cd /opt/fluxforge
cp .env.example .env
# Edit .env with production values (strong passwords, real SECRET_KEY)
nano .env

# Start everything
docker compose -f docker-compose.yml -f docker-compose.prod.yml up -d
```

### Deploying updates

After this initial setup, every merge to `main` on GitHub automatically:
1. Builds and pushes a new Docker image
2. SSH's into your server
3. Performs a zero-downtime rolling deploy
4. Validates health before completing

You never need to SSH into the server for a routine deployment.

---

## Contributing

Contributions are welcome. Here's how to get started:

**1. Fork and clone**
```bash
git clone https://github.com/<your-username>/FluxForge.git
cd FluxForge
```

**2. Create a feature branch**
```bash
git checkout -b feature/my-improvement
```

**3. Set up your dev environment**
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
```

**4. Make your changes and run checks**
```bash
ruff check app/ dags/ tests/     # lint
ruff format app/ dags/ tests/    # format
pytest tests/ -v                 # tests must pass
```

**5. Open a pull request**

The CI pipeline will run automatically. Make sure all checks pass before requesting a review.

### Code style

- **Formatting:** `ruff format` (Black-compatible)
- **Linting:** `ruff check` (Flake8-compatible)
- **Type hints:** Required on all public function signatures
- **Docstrings:** Google style, required on all public functions
- **No comments** explaining *what* — only *why* when non-obvious

---

## License

```
MIT License

Copyright (c) 2026 Rohan Patil

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
```

---

<div align="center">

Built with care by [Rohan Patil](https://github.com/RohanPatil2)

**⭐ Star this repo if it helped you build something.**

</div>
