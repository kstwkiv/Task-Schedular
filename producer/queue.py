"""
Redis connection and enqueue logic for the producer service.

Queue layout:
  queue:jobs      — LIST  (RPUSH to tail, BLPOP from head)
  queue:delayed   — SORTED SET (score = execute_at unix timestamp)
  queue:dead      — LIST  (dead-letter queue)
  processing:{id} — STRING with TTL (heartbeat / processing lock)
"""

from __future__ import annotations

import json
import logging
import os
import time
from typing import Optional
from uuid import UUID

import redis.asyncio as aioredis

from shared.schemas import QueueMessage

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Redis keys — centralised so workers and producers share the same constants
# ---------------------------------------------------------------------------

QUEUE_JOBS_KEY = "queue:jobs"
QUEUE_DELAYED_KEY = "queue:delayed"
QUEUE_DEAD_KEY = "queue:dead"
PROCESSING_KEY_PREFIX = "processing:"


def processing_key(job_id: str) -> str:
    return f"{PROCESSING_KEY_PREFIX}{job_id}"


# ---------------------------------------------------------------------------
# Connection factory
# ---------------------------------------------------------------------------

def _build_redis_url() -> str:
    host = os.getenv("REDIS_HOST", "redis")
    port = os.getenv("REDIS_PORT", "6379")
    db = os.getenv("REDIS_DB", "0")
    password = os.getenv("REDIS_PASSWORD", "")
    if password:
        return f"redis://:{password}@{host}:{port}/{db}"
    return f"redis://{host}:{port}/{db}"


_redis_client: Optional[aioredis.Redis] = None


async def get_redis() -> aioredis.Redis:
    """
    Returns a module-level singleton Redis client.
    Using a single client is safe — aioredis manages an internal connection pool.
    """
    global _redis_client
    if _redis_client is None:
        _redis_client = aioredis.from_url(
            _build_redis_url(),
            decode_responses=True,
            max_connections=int(os.getenv("REDIS_MAX_CONNECTIONS", "20")),
        )
    return _redis_client


async def close_redis() -> None:
    """Gracefully close the Redis connection pool on app shutdown."""
    global _redis_client
    if _redis_client is not None:
        await _redis_client.aclose()
        _redis_client = None


# ---------------------------------------------------------------------------
# Enqueue helpers
# ---------------------------------------------------------------------------

async def enqueue_job(
    redis: aioredis.Redis,
    job_id: UUID,
    job_type: str,
    priority: int = 0,
    retry_count: int = 0,
    delay_seconds: float = 0.0,
) -> None:
    """
    Push a job onto the appropriate Redis queue.

    - delay_seconds == 0  →  immediate queue (queue:jobs LIST)
    - delay_seconds  > 0  →  delayed queue  (queue:delayed SORTED SET)

    The message only carries the job_id; the worker fetches full details
    from Postgres.  This keeps queue messages small and avoids stale data.
    """
    message = QueueMessage(
        job_id=str(job_id),
        job_type=job_type,
        priority=priority,
        retry_count=retry_count,
        enqueued_at=time.time(),
    )
    payload = message.model_dump_json()

    if delay_seconds > 0:
        execute_at = time.time() + delay_seconds
        await redis.zadd(QUEUE_DELAYED_KEY, {payload: execute_at})
        logger.info(
            "job_enqueued_delayed",
            extra={
                "job_id": str(job_id),
                "delay_seconds": delay_seconds,
                "execute_at": execute_at,
            },
        )
    else:
        # RPUSH adds to the tail; BLPOP pops from the head → FIFO ordering.
        # Priority is handled at the application level: the producer could push
        # to a priority-specific key, but for simplicity we use a single queue
        # and workers sort by priority on pickup.
        await redis.rpush(QUEUE_JOBS_KEY, payload)
        logger.info(
            "job_enqueued",
            extra={"job_id": str(job_id), "job_type": job_type, "priority": priority},
        )


async def push_to_dead_letter(redis: aioredis.Redis, job_id: str) -> None:
    """Move a job to the dead-letter queue after exhausting all retries."""
    await redis.rpush(QUEUE_DEAD_KEY, job_id)
    logger.warning("job_moved_to_dead_letter", extra={"job_id": job_id})
