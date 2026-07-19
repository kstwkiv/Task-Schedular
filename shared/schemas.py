"""
Shared Pydantic schemas used by both producer and worker.
These define the contract for API requests/responses and internal queue messages.
"""

from __future__ import annotations

import re
import uuid
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator


class JobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    DEAD = "DEAD"


# ---------------------------------------------------------------------------
# Request / Response schemas (Producer API)
# ---------------------------------------------------------------------------

class JobCreateRequest(BaseModel):
    """Payload accepted by POST /jobs."""

    job_type: str = Field(
        ...,
        min_length=1,
        max_length=100,
        description="Registered task type (e.g. send_email, process_image)",
    )
    payload: Dict[str, Any] = Field(
        default_factory=dict,
        description="Arbitrary JSON payload forwarded to the task handler",
    )
    idempotency_key: Optional[str] = Field(
        None,
        max_length=255,
        description="Client-supplied deduplication key; same key returns the existing job",
    )
    priority: int = Field(
        default=0,
        ge=0,
        le=10,
        description="Higher value = higher priority (0-10)",
    )
    max_retries: int = Field(
        default=3,
        ge=0,
        le=10,
        description="Maximum retry attempts before the job moves to DEAD state",
    )

    @field_validator("job_type")
    @classmethod
    def job_type_must_be_slug(cls, v: str) -> str:
        """Enforce snake_case job types to match registry keys."""
        if not re.match(r"^[a-z][a-z0-9_]*$", v):
            raise ValueError("job_type must be lowercase snake_case (e.g. send_email)")
        return v


class JobResponse(BaseModel):
    """Full job representation returned by the API."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    idempotency_key: Optional[str]
    job_type: str
    payload: Dict[str, Any]
    status: JobStatus
    priority: int
    retry_count: int
    max_retries: int
    created_at: datetime
    updated_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    error_message: Optional[str]
    result: Optional[Dict[str, Any]]
    worker_id: Optional[str]


class JobListResponse(BaseModel):
    """Paginated job list returned by GET /jobs."""

    items: List[JobResponse]
    total: int
    page: int
    page_size: int
    has_next: bool


# ---------------------------------------------------------------------------
# Internal queue message schema
# ---------------------------------------------------------------------------

class QueueMessage(BaseModel):
    """
    The JSON object pushed onto Redis queue:jobs.
    Keeps the message small — worker fetches full details from Postgres.
    """

    job_id: str  # UUID as string for JSON serialisation
    job_type: str
    priority: int
    retry_count: int
    enqueued_at: float  # unix timestamp (time.time())


# ---------------------------------------------------------------------------
# Dashboard schemas
# ---------------------------------------------------------------------------

class DashboardStats(BaseModel):
    """Aggregate statistics returned by GET /dashboard/stats."""

    total_jobs: int
    by_status: Dict[str, int]
    avg_processing_time_seconds: Optional[float]
    failure_rate_percent: float
    dead_letter_queue_size: int


class RecentJob(BaseModel):
    """Lightweight job summary for the dashboard recent-jobs feed."""

    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    job_type: str
    status: JobStatus
    priority: int
    retry_count: int
    created_at: datetime
    completed_at: Optional[datetime]
    worker_id: Optional[str]
    error_message: Optional[str]
