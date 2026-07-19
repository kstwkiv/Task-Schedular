"""
Producer service entry point.

Exposes the FastAPI application used by Docker Compose / uvicorn.
Handles startup/shutdown lifecycle for the Redis connection pool.
"""

from __future__ import annotations

import contextlib
import logging
import os
import sys

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from producer.queue import close_redis, get_redis
from producer.routers import health, jobs

# ---------------------------------------------------------------------------
# Structured JSON logging setup
# ---------------------------------------------------------------------------

class JsonFormatter(logging.Formatter):
    """Minimal JSON log formatter — emits one JSON object per log record."""

    def format(self, record: logging.LogRecord) -> str:
        import json
        import traceback

        log_obj: dict = {
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "timestamp": self.formatTime(record, self.datefmt),
        }
        # Merge any extra fields passed to logger.info(..., extra={...})
        for key, value in record.__dict__.items():
            if key not in (
                "args", "asctime", "created", "exc_info", "exc_text",
                "filename", "funcName", "id", "levelname", "levelno",
                "lineno", "module", "msecs", "message", "msg", "name",
                "pathname", "process", "processName", "relativeCreated",
                "stack_info", "thread", "threadName",
            ):
                log_obj[key] = value

        if record.exc_info:
            log_obj["exception"] = traceback.format_exception(*record.exc_info)

        return json.dumps(log_obj, default=str)


def configure_logging() -> None:
    log_level = os.getenv("LOG_LEVEL", "INFO").upper()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(log_level)


configure_logging()
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# FastAPI application
# ---------------------------------------------------------------------------

@contextlib.asynccontextmanager
async def lifespan(app: FastAPI):
    """Manages startup and shutdown lifecycle."""
    logger.info("producer_starting")
    # Warm up the Redis connection pool so the first request is fast
    redis = await get_redis()
    await redis.ping()
    logger.info("producer_ready")
    yield
    logger.info("producer_shutting_down")
    await close_redis()
    logger.info("producer_stopped")


app = FastAPI(
    title="Distributed Task Scheduler — Producer",
    description=(
        "REST API for submitting and monitoring background jobs. "
        "Jobs are persisted in PostgreSQL and enqueued in Redis for worker pickup."
    ),
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

# ---------------------------------------------------------------------------
# Global exception handler — converts unhandled errors to JSON 500s
# ---------------------------------------------------------------------------

@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.exception(
        "unhandled_exception",
        extra={"path": request.url.path, "method": request.method},
    )
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
    )


# ---------------------------------------------------------------------------
# Router registration
# ---------------------------------------------------------------------------

app.include_router(health.router)
app.include_router(jobs.router)
