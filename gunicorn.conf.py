"""
Gunicorn configuration — FluxForge MLOps API.

Designed for a multi-core Linux host running async FastAPI workers backed by
uvloop.  Adjust ``workers`` and ``worker_connections`` to match your CPU and
expected concurrency profile.

Key performance decisions:
    worker_class = "uvicorn.workers.UvicornWorker"
        Each Gunicorn "worker" is an independent OS process running uvicorn's
        async ASGI server.  uvicorn detects uvloop at import time and uses it
        automatically — no explicit event-loop override is needed.

    workers = cpu_count * 2
        Async workers are IO-bound, not CPU-bound.  A 2× multiplier (vs. the
        traditional 2×CPU+1 for sync workers) gives ample concurrency without
        over-subscribing the process scheduler.  In a Docker container where
        CPU is capped (e.g. 1.0 CPU), this evaluates to 2 workers.

    max_requests + jitter
        Automatically restart workers after N requests.  This prevents slow
        memory leaks from accumulating indefinitely.  The jitter avoids a
        "thundering herd" of simultaneous restarts.

    preload_app = True
        The application module is loaded in the master process BEFORE forking.
        Workers inherit the already-loaded bytecode via copy-on-write, reducing
        startup time and memory footprint.  Note: async DB engine objects are
        created at import time; each fork inherits the engine but gets its own
        asyncpg connection pool (pools are not shared across OS processes).

    graceful_timeout = 30
        Workers finishing in-flight requests have 30 s before Gunicorn sends
        SIGKILL.  Keep below the nginx proxy_read_timeout (120 s) so upstream
        always times out before the worker is killed.
"""

from __future__ import annotations

import multiprocessing
import os

# ── Binding ─────────────────────────────────────────────────────────────────
bind = "0.0.0.0:8000"
backlog = 4096                         # OS listen() queue depth

# ── Workers ─────────────────────────────────────────────────────────────────
workers: int = max(2, multiprocessing.cpu_count() * 2)
worker_class = "uvicorn.workers.UvicornWorker"
worker_connections = 2000              # max simultaneous clients per worker
threads = 1                            # async workers are single-threaded

# ── Timeouts ─────────────────────────────────────────────────────────────────
timeout = 120                          # worker silent-death timeout (s)
graceful_timeout = 30                  # SIGTERM → SIGKILL window (s)
keepalive = 65                         # keep-alive in s (> nginx keepalive_timeout)

# ── Worker lifecycle ─────────────────────────────────────────────────────────
max_requests: int = 10_000             # restart worker after N requests
max_requests_jitter: int = 2_000      # randomise restart window
preload_app = True

# ── Payload limits ───────────────────────────────────────────────────────────
limit_request_line = 8190
limit_request_fields = 200
limit_request_field_size = 8190

# ── Logging ──────────────────────────────────────────────────────────────────
loglevel = os.getenv("GUNICORN_LOG_LEVEL", "info")
accesslog = "-"    # stdout
errorlog = "-"     # stderr
access_log_format = (
    '%(h)s %(l)s %(u)s %(t)s "%(r)s" %(s)s %(b)s "%(f)s" "%(a)s" %(L)ss'
)
logconfig_dict = {
    "version": 1,
    "disable_existing_loggers": False,
    "formatters": {
        "json": {
            "()": "structlog.stdlib.ProcessorFormatter",
            "processor": "structlog.processors.JSONRenderer()",
        },
    },
    "handlers": {
        "console": {
            "class": "logging.StreamHandler",
            "formatter": "json",
            "stream": "ext://sys.stderr",
        },
    },
    "root": {"level": loglevel.upper(), "handlers": ["console"]},
    "loggers": {
        "gunicorn.error": {"propagate": True},
        "gunicorn.access": {"propagate": True},
    },
}

# ── Server hooks ─────────────────────────────────────────────────────────────
def worker_exit(server, worker) -> None:   # noqa: ANN001
    """Log when a worker exits so infra alerts can be calibrated."""
    server.log.info("worker_exit pid=%s", worker.pid)


def on_starting(server) -> None:           # noqa: ANN001
    """Emit startup metadata for ops tooling."""
    server.log.info(
        "gunicorn_starting workers=%s worker_class=%s",
        workers,
        worker_class,
    )
