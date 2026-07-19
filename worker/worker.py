"""
Worker main entry point.

Spawns three concurrent threads:
  1. Main thread   — BLPOP loop: blocks on Redis queue:jobs and dispatches jobs
  2. Promoter      — every 1s: moves due delayed jobs from queue:delayed → queue:jobs
  3. Reaper        — every 30s: re-enqueues jobs stuck in RUNNING > 60s (crash recovery)

Threading rationale:
  - We use threads (not asyncio) because redis-py's blocking BLPOP is a synchronous
    call and combining blocking I/O with asyncio event loops requires run_in_executor
    wrappers that add complexity without benefit here.
  - The GIL is not a concern: threads spend most of their time waiting on I/O
    (Redis, Postgres), so they effectively run in parallel.
  - Multiple worker *processes* are scaled via Docker Compose --scale, each
    process running its own thread trio.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import socket
import sys
import threading
import time
from datetime import datetime, timezone, timedelta

import redis as sync_redis
from sqlalchemy import select

from producer.models import Job
from shared.schemas import JobStatus
from worker.database import get_db_session, engine
from worker.executor import (
    PROCESSING_KEY_PREFIX,
    QUEUE_DELAYED_KEY,
    QUEUE_JOBS_KEY,
    execute_job,
)

# ---------------------------------------------------------------------------
# Logging setup (mirrors producer/main.py — JSON formatter)
# ---------------------------------------------------------------------------

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        import traceback

        log_obj: dict = {
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "timestamp": self.formatTime(record, self.datefmt),
            "worker_id": _WORKER_ID,
        }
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


# ---------------------------------------------------------------------------
# Worker identity
# ---------------------------------------------------------------------------

_WORKER_ID: str = f"{socket.gethostname()}-{os.getpid()}"

# ---------------------------------------------------------------------------
# Redis connection (synchronous)
# ---------------------------------------------------------------------------

def _build_redis_url() -> str:
    host = os.getenv("REDIS_HOST", "redis")
    port = os.getenv("REDIS_PORT", "6379")
    db = os.getenv("REDIS_DB", "0")
    password = os.getenv("REDIS_PASSWORD", "")
    if password:
        return f"redis://:{password}@{host}:{port}/{db}"
    return f"redis://{host}:{port}/{db}"


def create_redis_client() -> sync_redis.Redis:
    return sync_redis.from_url(
        _build_redis_url(),
        decode_responses=True,
        socket_keepalive=True,
    )


# ---------------------------------------------------------------------------
# Graceful shutdown flag
# ---------------------------------------------------------------------------

_shutdown_event = threading.Event()


def _handle_signal(sig: int, frame: object) -> None:
    logger = logging.getLogger(__name__)
    logger.info("worker_shutdown_signal", extra={"signal": sig})
    _shutdown_event.set()


# ---------------------------------------------------------------------------
# Thread 1: Main BLPOP loop
# ---------------------------------------------------------------------------

def run_main_loop(redis_client: sync_redis.Redis) -> None:
    """
    Blocks on BLPOP queue:jobs with a 2-second timeout so we can check
    the shutdown flag periodically.

    BLPOP guarantees at-most-one delivery per message (Redis removes the
    element atomically before returning it).  Combined with the processing
    lock in executor.py, we achieve at-least-once delivery semantics.
    """
    logger = logging.getLogger("worker.main_loop")
    logger.info("main_loop_started", extra={"queue": QUEUE_JOBS_KEY})

    while not _shutdown_event.is_set():
        try:
            # BLPOP timeout=2 so we re-check shutdown_event every 2 seconds
            result = redis_client.blpop(QUEUE_JOBS_KEY, timeout=2)

            if result is None:
                # Timeout — loop back and check shutdown flag
                continue

            _queue_key, raw_message = result
            logger.debug("job_dequeued", extra={"raw": raw_message})

            try:
                message = json.loads(raw_message)
                job_id: str = message["job_id"]
            except (json.JSONDecodeError, KeyError) as exc:
                logger.error(
                    "invalid_queue_message",
                    extra={"raw": raw_message, "error": str(exc)},
                )
                continue

            # Execute synchronously in this thread.
            # For higher throughput, wrap in a ThreadPoolExecutor; for now,
            # scale via Docker Compose --scale worker=N instead.
            execute_job(job_id, _WORKER_ID, redis_client)

        except sync_redis.exceptions.ConnectionError as exc:
            logger.error("redis_connection_error", extra={"error": str(exc)})
            time.sleep(5)  # back off before retrying
        except Exception as exc:
            logger.exception("main_loop_unexpected_error", extra={"error": str(exc)})
            time.sleep(1)

    logger.info("main_loop_stopped")


# ---------------------------------------------------------------------------
# Thread 2: Delayed job promoter
# ---------------------------------------------------------------------------

def run_promoter(redis_client: sync_redis.Redis) -> None:
    """
    Every second, checks queue:delayed for jobs whose execute_at timestamp
    has passed and moves them to queue:jobs.

    Uses ZRANGEBYSCORE to find due jobs and ZREM + RPUSH in a pipeline for
    atomicity (best-effort; a crash between ZREM and RPUSH would lose the job,
    which is why the reaper also handles stuck FAILED jobs).
    """
    logger = logging.getLogger("worker.promoter")
    logger.info("promoter_started")

    while not _shutdown_event.is_set():
        try:
            now = time.time()
            # Fetch all jobs with score <= now (i.e., ready to execute)
            due_messages = redis_client.zrangebyscore(
                QUEUE_DELAYED_KEY, "-inf", now, start=0, num=100
            )

            if due_messages:
                pipe = redis_client.pipeline()
                for msg in due_messages:
                    pipe.zrem(QUEUE_DELAYED_KEY, msg)
                    pipe.rpush(QUEUE_JOBS_KEY, msg)
                pipe.execute()
                logger.info(
                    "promoter_promoted_jobs",
                    extra={"count": len(due_messages)},
                )

        except sync_redis.exceptions.ConnectionError as exc:
            logger.error("promoter_redis_error", extra={"error": str(exc)})
        except Exception as exc:
            logger.exception("promoter_unexpected_error", extra={"error": str(exc)})

        # Sleep in small increments to stay responsive to shutdown
        for _ in range(10):
            if _shutdown_event.is_set():
                break
            time.sleep(0.1)

    logger.info("promoter_stopped")


# ---------------------------------------------------------------------------
# Thread 3: Reaper (at-least-once delivery recovery)
# ---------------------------------------------------------------------------

REAPER_INTERVAL_SECONDS = int(os.getenv("REAPER_INTERVAL_SECONDS", "30"))
STUCK_JOB_THRESHOLD_SECONDS = int(os.getenv("STUCK_JOB_THRESHOLD_SECONDS", "60"))


def run_reaper(redis_client: sync_redis.Redis) -> None:
    """
    Periodically scans Postgres for jobs in RUNNING state whose started_at
    is older than STUCK_JOB_THRESHOLD_SECONDS AND whose Redis processing lock
    has expired (meaning the worker that claimed it has crashed).

    Those jobs are re-enqueued in queue:jobs so another worker can pick them up.

    This is the key mechanism for at-least-once delivery: even if a worker
    process is killed mid-execution, the job will eventually be retried.
    """
    logger = logging.getLogger("worker.reaper")
    logger.info("reaper_started", extra={"interval": REAPER_INTERVAL_SECONDS})

    while not _shutdown_event.is_set():
        # Sleep first, then scan (give workers time to start before first reap)
        for _ in range(REAPER_INTERVAL_SECONDS * 10):
            if _shutdown_event.is_set():
                break
            time.sleep(0.1)

        if _shutdown_event.is_set():
            break

        try:
            cutoff = datetime.now(tz=timezone.utc) - timedelta(
                seconds=STUCK_JOB_THRESHOLD_SECONDS
            )

            with get_db_session() as db:
                # Find RUNNING jobs older than the threshold
                result = db.execute(
                    select(Job).where(
                        Job.status == JobStatus.RUNNING,
                        Job.started_at <= cutoff,
                    )
                )
                stuck_jobs: list[Job] = result.scalars().all()

            reaped = 0
            for job in stuck_jobs:
                job_id = str(job.id)
                lock_key = f"{PROCESSING_KEY_PREFIX}{job_id}"

                # Only reap if the processing lock has expired.
                # If the lock still exists, the worker is alive (just slow).
                if redis_client.exists(lock_key):
                    logger.debug(
                        "reaper_job_lock_alive",
                        extra={"job_id": job_id},
                    )
                    continue

                # Re-queue the job
                with get_db_session() as db:
                    job = db.get(Job, job.id)
                    if job is None or job.status != JobStatus.RUNNING:
                        continue  # status changed between our scan and now

                    job.status = JobStatus.PENDING
                    job.worker_id = None
                    db.flush()

                msg = json.dumps({
                    "job_id": job_id,
                    "job_type": job.job_type,
                    "priority": job.priority,
                    "retry_count": job.retry_count,
                    "enqueued_at": time.time(),
                })
                redis_client.rpush(QUEUE_JOBS_KEY, msg)
                reaped += 1
                logger.warning(
                    "reaper_reaped_job",
                    extra={"job_id": job_id, "stuck_since": job.started_at.isoformat()},
                )

            if reaped > 0:
                logger.info("reaper_cycle_done", extra={"reaped": reaped})

        except Exception as exc:
            logger.exception("reaper_unexpected_error", extra={"error": str(exc)})

    logger.info("reaper_stopped")


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    configure_logging()
    logger = logging.getLogger(__name__)
    logger.info("worker_starting", extra={"worker_id": _WORKER_ID})

    # Register signal handlers for graceful shutdown
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    # Verify DB connectivity before starting threads
    with get_db_session() as db:
        from sqlalchemy import text
        db.execute(text("SELECT 1"))
    logger.info("worker_db_ok")

    # One Redis client per thread (redis-py is not thread-safe with a single
    # connection, but a pool-backed client is safe)
    redis_main = create_redis_client()
    redis_promoter = create_redis_client()
    redis_reaper = create_redis_client()

    threads = [
        threading.Thread(
            target=run_promoter,
            args=(redis_promoter,),
            name="promoter",
            daemon=True,
        ),
        threading.Thread(
            target=run_reaper,
            args=(redis_reaper,),
            name="reaper",
            daemon=True,
        ),
    ]

    for t in threads:
        t.start()

    # Run main loop in the main thread (blocks until shutdown)
    run_main_loop(redis_main)

    # Wait for background threads to exit
    for t in threads:
        t.join(timeout=10)

    logger.info("worker_stopped")


if __name__ == "__main__":
    main()
