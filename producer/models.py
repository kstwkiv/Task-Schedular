"""
SQLAlchemy ORM model for the jobs table.
Uses the async-compatible mapped_column / DeclarativeBase style (SQLAlchemy 2.x).

Database compatibility:
  - PostgreSQL (production): uses native UUID, JSONB, and ENUM types.
  - SQLite (unit tests): falls back to String/Text/JSON via type coercion.
    SQLAlchemy handles the dialect dispatch automatically.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Dict, Optional

from sqlalchemy import (
    DateTime,
    Enum as SAEnum,
    Integer,
    JSON,
    String,
    Text,
    TypeDecorator,
    func,
    types,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from shared.schemas import JobStatus


# ---------------------------------------------------------------------------
# Cross-dialect UUID type
# ---------------------------------------------------------------------------

class UUIDType(TypeDecorator):
    """
    Stores UUIDs as native UUID on PostgreSQL and as VARCHAR(36) on SQLite.
    Always returns Python uuid.UUID objects on retrieval.
    """
    impl = String(36)
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import UUID as PG_UUID
            return dialect.type_descriptor(PG_UUID(as_uuid=True))
        return dialect.type_descriptor(String(36))

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, uuid.UUID):
            return value if dialect.name == "postgresql" else str(value)
        return value

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, uuid.UUID):
            return value
        return uuid.UUID(str(value))


# ---------------------------------------------------------------------------
# Cross-dialect JSONB type
# ---------------------------------------------------------------------------

class JSONBType(TypeDecorator):
    """
    Uses native JSONB on PostgreSQL and JSON (text) on SQLite.
    Always returns Python dicts/lists on retrieval.
    """
    impl = JSON
    cache_ok = True

    def load_dialect_impl(self, dialect):
        if dialect.name == "postgresql":
            from sqlalchemy.dialects.postgresql import JSONB
            return dialect.type_descriptor(JSONB())
        return dialect.type_descriptor(JSON())


# ---------------------------------------------------------------------------
# ORM Model
# ---------------------------------------------------------------------------

class Base(DeclarativeBase):
    pass


class Job(Base):
    """ORM representation of the `jobs` table."""

    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUIDType,
        primary_key=True,
        default=uuid.uuid4,
        comment="Globally unique job identifier",
    )
    idempotency_key: Mapped[Optional[str]] = mapped_column(
        String(255),
        unique=True,
        nullable=True,
        index=True,
        comment="Client-supplied deduplication key",
    )
    job_type: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        comment="Registered task type identifier",
    )
    payload: Mapped[Dict[str, Any]] = mapped_column(
        JSONBType,
        nullable=False,
        default=dict,
        comment="Arbitrary input data forwarded to the task handler",
    )
    status: Mapped[JobStatus] = mapped_column(
        # create_type=False: the ENUM type is created by init.sql, not SA.
        # On SQLite this renders as VARCHAR which works fine.
        SAEnum(JobStatus, name="job_status", create_type=False),
        nullable=False,
        default=JobStatus.PENDING,
        index=True,
    )
    priority: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        comment="Higher value = higher priority (0-10)",
    )
    retry_count: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
    )
    max_retries: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=3,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
    started_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    completed_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    error_message: Mapped[Optional[str]] = mapped_column(
        Text,
        nullable=True,
    )
    result: Mapped[Optional[Dict[str, Any]]] = mapped_column(
        JSONBType,
        nullable=True,
        comment="Task output stored on successful completion",
    )
    worker_id: Mapped[Optional[str]] = mapped_column(
        String(255),
        nullable=True,
        comment="Identifier of the worker process that executed this job",
    )

    def __repr__(self) -> str:
        return f"<Job id={self.id} type={self.job_type} status={self.status}>"
