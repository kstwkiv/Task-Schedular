"""
Async SQLAlchemy engine and session factory for the producer service.

Uses asyncpg as the PostgreSQL driver.  The session is injected into FastAPI
route handlers via the `get_db` dependency.

Design note: the engine is created lazily (on first request) rather than at
module import time.  This allows unit tests to import the module without
having asyncpg installed — tests override the get_db dependency entirely.
"""

from __future__ import annotations

import logging
import os
from typing import AsyncGenerator, Optional

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Build DSN from environment variables
# ---------------------------------------------------------------------------

def _build_dsn() -> str:
    """
    Construct the asyncpg DSN from individual env vars so that secrets are
    never hard-coded.  Falls back to sane defaults suitable for docker-compose.
    """
    user = os.getenv("POSTGRES_USER", "scheduler")
    password = os.getenv("POSTGRES_PASSWORD", "scheduler_pass")
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    db = os.getenv("POSTGRES_DB", "scheduler")
    return f"postgresql+asyncpg://{user}:{password}@{host}:{port}/{db}"


# ---------------------------------------------------------------------------
# Lazy engine + session factory
# ---------------------------------------------------------------------------

_engine: Optional[AsyncEngine] = None
_session_factory: Optional[async_sessionmaker] = None


def _get_engine() -> AsyncEngine:
    """Returns the module-level engine, creating it on first call."""
    global _engine
    if _engine is None:
        _engine = create_async_engine(
            _build_dsn(),
            pool_size=int(os.getenv("DB_POOL_SIZE", "10")),
            max_overflow=int(os.getenv("DB_MAX_OVERFLOW", "20")),
            pool_pre_ping=True,
            echo=os.getenv("DB_ECHO", "false").lower() == "true",
        )
    return _engine


def _get_session_factory() -> async_sessionmaker:
    global _session_factory
    if _session_factory is None:
        _session_factory = async_sessionmaker(
            bind=_get_engine(),
            expire_on_commit=False,
            class_=AsyncSession,
        )
    return _session_factory


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """
    FastAPI dependency that yields an AsyncSession and guarantees cleanup.

    Usage::

        @router.post("/jobs")
        async def create_job(db: AsyncSession = Depends(get_db)):
            ...
    """
    factory = _get_session_factory()
    async with factory() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()
