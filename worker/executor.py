"""
Job executor: fetches job from Postgres, runs the registered task handler,
and writes the result (or failure) back to Postgres + Redis.

Retry logic:
    delay = min(2^retry_count * BASE_DELAY_SECONDS, MAX_DELAY_SECONDS)

This implements exponential backoff with a ceiling, which prevents a single
bad job from flooding the queue after many retries.
"""

from __future__ import annotations

import logging
import math
import os
import time
import uuid
from datetime import datetime, timezone

import redis as sync_redis

from producer.models import Job
from shared.schemas import JobStatus
from worker.database import get_db_session
from worker.tasks.registry import get_handler

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Retry configuration (tunable via env vars)
# ---------------------------------------------------------------------------

BASE_DELAY_SECONDS = float(os.getenv("RETRY_BASE_DELAY_SECONDS", "5"))
MAX_DELAY_SECONDS = float(os.getenv("RETRY_MAX_DELAY_SECONDS", "300"))  # 5 min cap

# Redis queue / lock keys (must match producer/queue.py)
QUEUE_JOBS_KEY = "queue:jobs"
QUEUE_DELAYED_KEY = "queue:delayed"
QUEUE_DEAD_KEY = "queue:dead"
PROCESSING_KEY_PREFIX = "processing:"
PROCESSING_TTL_SECONDS = int(os.getenv("PROCESSING_TTL_SECONDS", "120"))


def _processing_key(job_id: str) -> str:
    return f"{PROCESSING_KEY_PREFIX}{job_id}"


def _backoff_delay(retry_count: int) -> float:
    """
    Exponential backoff formula:
        delay = min(2^retry_count * BASE_DELAY, MAX_DELAY)
    """
    return min(math.pow(2, retry_count) * BASE_DELAY_SECONDS, MAX_DELAY_SECONDS)


def execute_job(
    job_id: str,
    worker_id: str,
    redis_client: sync_redis.Redis,
) -> None:
    """
    Full job execution lifecycle for a single job.

    Steps:
      1. Load job from Postgres (fresh read to avoid stale data)
      2. Idempotency guard: skip if already COMPLETED
      3. Acquire Redis processing lock (TTL heartbeat)
      4. Mark job RUNNING in Postgres
      5. Invoke task handler
      6. On success: mark COMPLETED, store result
      7. On failure: increment retry_count; re-enqueue with backoff OR move to DEAD
    """
    logger.info("executor_start", extra={"job_id": job_id, "worker_id": worker_id})

    # --- Step 1: Load job ---
    with get_db_session() as db:
        job: Job | None = db.get(Job, uuid.UUID(job_id))
        if job is None:
            logger.error("executor_job_not_found", extra={"job_id": job_id})
            return

        # --- Step 2: Idempotency guard ---
        # A job might have been re-enqueued by the reaper even though it already
        # completed (race condition).  Skip silently.
        if job.status == JobStatus.COMPLETED:
            logger.info(
                "executor_skip_completed",
                extra={"job_id": job_id, "status": job.status},
            )
            return

        # If the job is DEAD, don't execute it.
        if job.status == JobStatus.DEAD:
            logger.warning(
                "executor_skip_dead",
                extra={"job_id": job_id},
            )
            return

        # --- Step 3: Acquire processing lock ---
        # SETNX + EXPIRE (via SET NX EX) ensures only one worker processes a job
        # even when multiple workers pop the same message (shouldn't happen with
        # BLPOP, but guards against reaper re-enqueue races).
        lock_acquired = redis_client.set(
            _processing_key(job_id),
            worker_id,
            nx=True,          # only set if key does not exist
            ex=PROCESSING_TTL_SECONDS,
        )
        if not lock_acquired:
            logger.warning(
                "executor_lock_not_acquired",
                extra={"job_id": job_id, "worker_id": worker_id},
            )
            return  # another worker is already processing this job

        # --- Step 4: Mark RUNNING ---
        job.status = JobStatus.RUNNING
        job.worker_id = worker_id
        job.started_at = datetime.now(tz=timezone.utc)
        db.flush()

    # --- Step 5: Invoke task handler (outside DB session to avoid long-held txn) ---
    job_type = job.job_type
    payload = job.payload
    retry_count = job.retry_count
    max_retries = job.max_retries

    result: dict | None = None
    error: Exception | None = None

    try:
        handler = get_handler(job_type)
        result = handler(payload)
        logger.info(
            "executor_task_success",
            extra={"job_id": job_id, "job_type": job_type},
        )
    except Exception as exc:
        error = exc
        logger.warning(
            "executor_task_failed",
            extra={
                "job_id": job_id,
                "job_type": job_type,
                "error": str(exc),
                "retry_count": retry_count,
                "max_retries": max_retries,
            },
        )

    # --- Step 6/7: Persist outcome ---
    with get_db_session() as db:
        job = db.get(Job, uuid.UUID(job_id))
        if job is None:
            logger.error("executor_job_disappeared", extra={"job_id": job_id})
            return

        if error is None:
            # SUCCESS
            job.status = JobStatus.COMPLETED
            job.result = result
            job.completed_at = datetime.now(tz=timezone.utc)
            job.error_message = None
            db.flush()
            # Release the processing lock immediately on success
            redis_client.delete(_processing_key(job_id))
            logger.info("executor_job_completed", extra={"job_id": job_id})

        else:
            # FAILURE
            new_retry_count = retry_count + 1
            job.retry_count = new_retry_count
            job.error_message = str(error)

            if new_retry_count < max_retries:
                # Re-enqueue with exponential backoff
                delay = _backoff_delay(new_retry_count)
                job.status = JobStatus.FAILED
                db.flush()

                execute_at = time.time() + delay
                # Re-encode the queue message for the delayed set
                import json
                msg = json.dumps({
                    "job_id": job_id,
                    "job_type": job_type,
                    "priority": job.priority,
                    "retry_count": new_retry_count,
                    "enqueued_at": time.time(),
                })
                redis_client.zadd(QUEUE_DELAYED_KEY, {msg: execute_at})
                logger.info(
                    "executor_job_requeued",
                    extra={
                        "job_id": job_id,
                        "retry_count": new_retry_count,
                        "delay_seconds": delay,
                        "execute_at": execute_at,
                    },
                )
            else:
                # Exhausted retries → DEAD
                job.status = JobStatus.DEAD
                job.completed_at = datetime.now(tz=timezone.utc)
                db.flush()

                redis_client.rpush(QUEUE_DEAD_KEY, job_id)
                logger.error(
                    "executor_job_dead",
                    extra={
                        "job_id": job_id,
                        "retry_count": new_retry_count,
                        "error": str(error),
                    },
                )

            # Release processing lock
            redis_client.delete(_processing_key(job_id))
