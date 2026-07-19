"""
Health-check endpoint.

Returns 200 if the service can reach both Postgres and Redis, otherwise 503.
This is used by Docker Compose depends_on healthcheck and by load balancers.
"""

from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from producer.database import get_db
from producer.queue import get_redis

logger = logging.getLogger(__name__)

router = APIRouter(tags=["health"])


@router.get(
    "/health",
    summary="Service health check",
    response_description="Returns OK when all dependencies are reachable",
)
async def health_check(
    db: AsyncSession = Depends(get_db),
) -> dict:
    """
    Performs live connectivity checks against Postgres and Redis.
    Intended for use by Docker Compose healthchecks and orchestrators.
    """
    errors: list[str] = []

    # --- Postgres ping ---
    try:
        await db.execute(text("SELECT 1"))
    except Exception as exc:
        logger.error("health_check_postgres_failed", extra={"error": str(exc)})
        errors.append(f"postgres: {exc}")

    # --- Redis ping ---
    try:
        redis = await get_redis()
        await redis.ping()
    except Exception as exc:
        logger.error("health_check_redis_failed", extra={"error": str(exc)})
        errors.append(f"redis: {exc}")

    if errors:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail={"status": "unhealthy", "errors": errors},
        )

    return {"status": "ok"}
