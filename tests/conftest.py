"""
pytest fixtures shared across all test modules.

Test strategy:
  - FastAPI routes are tested via httpx.AsyncClient with an in-memory SQLite
    database (via aiosqlite) to avoid requiring a live Postgres instance in CI.
  - Redis is mocked using fakeredis for unit tests.
  - Integration tests (marked with @pytest.mark.integration) require
    docker-compose services and are skipped in normal CI.
"""

from __future__ import annotations

import asyncio
import os
import sys
import uuid
from typing import AsyncGenerator
from unittest.mock import AsyncMock, MagicMock

# ---------------------------------------------------------------------------
# Add project root to sys.path so `producer`, `worker`, `shared` are importable
# ---------------------------------------------------------------------------
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# Override env vars before any application imports so no real DB/Redis is hit
os.environ.setdefault("POSTGRES_HOST", "localhost")
os.environ.setdefault("POSTGRES_USER", "test")
os.environ.setdefault("POSTGRES_PASSWORD", "test")
os.environ.setdefault("POSTGRES_DB", "test")
os.environ.setdefault("REDIS_HOST", "localhost")

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import StaticPool

from producer.models import Base
from shared.schemas import JobStatus


# ---------------------------------------------------------------------------
# Event loop fixture (pytest-asyncio)
# ---------------------------------------------------------------------------

@pytest.fixture(scope="session")
def event_loop():
    """Use a single event loop for the entire test session."""
    loop = asyncio.new_event_loop()
    yield loop
    loop.close()


# ---------------------------------------------------------------------------
# In-memory async SQLite engine (replaces Postgres for unit tests)
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture(scope="session")
async def async_engine():
    """Creates a shared in-memory SQLite engine for the session."""
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        echo=False,
    )
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    yield engine
    await engine.dispose()


@pytest_asyncio.fixture
async def db_session(async_engine) -> AsyncGenerator[AsyncSession, None]:
    """Provides a per-test async DB session that rolls back after each test."""
    factory = async_sessionmaker(
        bind=async_engine,
        expire_on_commit=False,
        class_=AsyncSession,
    )
    async with factory() as session:
        yield session
        await session.rollback()


# ---------------------------------------------------------------------------
# Mock Redis (fakeredis or fallback MagicMock)
# ---------------------------------------------------------------------------

@pytest.fixture
def mock_redis():
    """
    Returns a fakeredis async client (thread-local, per-test).
    The FakeRedis instance is reset for each test to prevent state leakage.
    """
    import fakeredis.aioredis as fakeredis_async
    fake = fakeredis_async.FakeRedis(decode_responses=True)
    return fake


# ---------------------------------------------------------------------------
# FastAPI test client
# ---------------------------------------------------------------------------

@pytest_asyncio.fixture
async def client(db_session: AsyncSession, mock_redis) -> AsyncGenerator[AsyncClient, None]:
    """
    Returns an httpx AsyncClient wired to the FastAPI producer app.

    Overrides:
      - get_db    → yields the test db_session (SQLite in-memory)
      - get_redis → returns the fake/mock Redis client

    Also patches the module-level Redis singleton in producer.queue so that
    any direct calls to get_redis() within helper functions (like enqueue_job)
    also receive the test client.
    """
    from producer.main import app
    from producer.database import get_db
    import producer.queue as queue_module

    async def override_get_db():
        try:
            yield db_session
            await db_session.commit()
        except Exception:
            await db_session.rollback()
            raise

    async def override_get_redis():
        return mock_redis

    app.dependency_overrides[get_db] = override_get_db
    app.dependency_overrides[queue_module.get_redis] = override_get_redis

    # Also patch the module-level singleton so direct get_redis() calls use the mock
    original_client = queue_module._redis_client
    queue_module._redis_client = mock_redis

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
    ) as ac:
        yield ac

    app.dependency_overrides.clear()
    queue_module._redis_client = original_client


# ---------------------------------------------------------------------------
# Sample job factory
# ---------------------------------------------------------------------------

def make_job_payload(
    job_type: str = "send_email",
    payload: dict | None = None,
    idempotency_key: str | None = None,
    priority: int = 0,
    max_retries: int = 3,
) -> dict:
    return {
        "job_type": job_type,
        "payload": payload or {"to": "test@example.com", "subject": "Test"},
        "idempotency_key": idempotency_key,
        "priority": priority,
        "max_retries": max_retries,
    }
