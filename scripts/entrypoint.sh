#!/usr/bin/env bash
# ── FluxForge API entrypoint ───────────────────────────────────────────────
# Waits for Postgres to be ready, runs DB migrations, then starts the server.
set -euo pipefail

echo "[entrypoint] Starting FluxForge API..."

# ── Wait for PostgreSQL ────────────────────────────────────────────────────
MAX_RETRIES=30
RETRY=0
until python -c "
import psycopg2, os, sys
try:
    psycopg2.connect(os.environ['DATABASE_URL'])
    sys.exit(0)
except Exception:
    sys.exit(1)
" 2>/dev/null; do
    RETRY=$((RETRY + 1))
    if [ "$RETRY" -ge "$MAX_RETRIES" ]; then
        echo "[entrypoint] ERROR: Postgres not reachable after ${MAX_RETRIES} attempts. Aborting."
        exit 1
    fi
    echo "[entrypoint] Waiting for Postgres... (attempt ${RETRY}/${MAX_RETRIES})"
    sleep 2
done
echo "[entrypoint] Postgres is up."

# ── Launch server ──────────────────────────────────────────────────────────
# In production use Gunicorn with Uvicorn workers for multi-process concurrency.
# In development, use uvicorn directly with --reload.
if [ "${APP_ENV:-development}" = "production" ]; then
    echo "[entrypoint] Starting Gunicorn (production mode)..."
    exec gunicorn app.main:app \
        --workers "${GUNICORN_WORKERS:-4}" \
        --worker-class uvicorn.workers.UvicornWorker \
        --bind 0.0.0.0:8000 \
        --timeout 120 \
        --graceful-timeout 30 \
        --keep-alive 5 \
        --access-logfile - \
        --error-logfile - \
        --log-level info
else
    echo "[entrypoint] Starting Uvicorn (development mode)..."
    exec uvicorn app.main:app \
        --host 0.0.0.0 \
        --port 8000 \
        --reload \
        --log-level debug
fi
