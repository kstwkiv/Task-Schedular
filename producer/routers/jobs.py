"""
Job management endpoints.

POST   /jobs           — create (or retrieve idempotent) job
GET    /jobs/{job_id}  — retrieve a single job by UUID
GET    /jobs           — paginated list with optional status filter
"""

from __future__ import annotations

import logging
import uuid
from typing import Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Response, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from producer.database import get_db
from producer.models import Job
from producer.queue import enqueue_job, get_redis
from shared.schemas import (
    JobCreateRequest,
    JobListResponse,
    JobResponse,
    JobStatus,
)

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/jobs", tags=["jobs"])


# ---------------------------------------------------------------------------
# POST /jobs
# ---------------------------------------------------------------------------

@router.post(
    "",
    response_model=JobResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new job",
    responses={
        200: {"description": "Existing job returned (idempotent)"},
        201: {"description": "New job created"},
        422: {"description": "Validation error"},
    },
)
async def create_job(
    body: JobCreateRequest,
    response: Response,
    db: AsyncSession = Depends(get_db),
) -> JobResponse:
    """
    Creates a new job and enqueues it for processing.

    **Idempotency**: if `idempotency_key` is supplied and a job with that key
    already exists, the existing job is returned with HTTP 200 instead of
    creating a duplicate.
    """
    # --- Idempotency check ---
    if body.idempotency_key:
        existing = await _find_by_idempotency_key(db, body.idempotency_key)
        if existing is not None:
            logger.info(
                "idempotent_job_hit",
                extra={
                    "idempotency_key": body.idempotency_key,
                    "job_id": str(existing.id),
                },
            )
            # Override the default 201 status code to 200 on a cache hit.
            # FastAPI uses the route-level status_code by default, so we
            # must explicitly set response.status_code here.
            response.status_code = status.HTTP_200_OK
            return JobResponse.model_validate(existing)

    # --- Create new job record ---
    job = Job(
        id=uuid.uuid4(),
        idempotency_key=body.idempotency_key,
        job_type=body.job_type,
        payload=body.payload,
        status=JobStatus.PENDING,
        priority=body.priority,
        retry_count=0,
        max_retries=body.max_retries,
    )
    db.add(job)
    await db.flush()  # assign DB-generated timestamps without committing yet

    # --- Enqueue in Redis ---
    # We enqueue AFTER the DB insert so the worker can always fetch from Postgres.
    # The transaction is committed by the get_db dependency after the route returns.
    redis = await get_redis()
    await enqueue_job(
        redis,
        job_id=job.id,
        job_type=job.job_type,
        priority=job.priority,
        retry_count=0,
    )

    logger.info(
        "job_created",
        extra={
            "job_id": str(job.id),
            "job_type": job.job_type,
            "priority": job.priority,
        },
    )
    return JobResponse.model_validate(job)


# ---------------------------------------------------------------------------
# GET /jobs/{job_id}
# ---------------------------------------------------------------------------

@router.get(
    "/{job_id}",
    response_model=JobResponse,
    summary="Get job by ID",
)
async def get_job(
    job_id: uuid.UUID,
    db: AsyncSession = Depends(get_db),
) -> JobResponse:
    """Returns the current state of a single job, including result and errors."""
    job = await _get_job_or_404(db, job_id)
    return JobResponse.model_validate(job)


# ---------------------------------------------------------------------------
# GET /jobs
# ---------------------------------------------------------------------------

@router.get(
    "",
    response_model=JobListResponse,
    summary="List jobs (paginated)",
)
async def list_jobs(
    status_filter: Optional[JobStatus] = Query(
        None,
        alias="status",
        description="Filter by job status",
    ),
    page: int = Query(1, ge=1, description="Page number (1-indexed)"),
    page_size: int = Query(20, ge=1, le=100, description="Items per page"),
    db: AsyncSession = Depends(get_db),
) -> JobListResponse:
    """
    Returns a paginated list of jobs, optionally filtered by status.

    Use `?status=PENDING` to poll for pending work, or `?status=FAILED` to
    inspect failures.
    """
    offset = (page - 1) * page_size

    # Build base query
    base_query = select(Job)
    count_query = select(func.count()).select_from(Job)

    if status_filter is not None:
        base_query = base_query.where(Job.status == status_filter)
        count_query = count_query.where(Job.status == status_filter)

    # Get total count
    total_result = await db.execute(count_query)
    total = total_result.scalar_one()

    # Fetch page
    paginated_query = (
        base_query.order_by(Job.created_at.desc()).offset(offset).limit(page_size)
    )
    result = await db.execute(paginated_query)
    jobs = result.scalars().all()

    return JobListResponse(
        items=[JobResponse.model_validate(j) for j in jobs],
        total=total,
        page=page,
        page_size=page_size,
        has_next=(offset + len(jobs)) < total,
    )


# ---------------------------------------------------------------------------
# Private helpers
# ---------------------------------------------------------------------------

async def _find_by_idempotency_key(
    db: AsyncSession, key: str
) -> Optional[Job]:
    result = await db.execute(
        select(Job).where(Job.idempotency_key == key)
    )
    return result.scalar_one_or_none()


async def _get_job_or_404(db: AsyncSession, job_id: uuid.UUID) -> Job:
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job {job_id} not found",
        )
    return job
