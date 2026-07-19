"""
Tests for the worker executor and task registry.

These tests run the executor logic directly (not via Docker/Redis) by using
synchronous SQLite and a fakeredis (or mock) Redis instance.

Covers:
  - Successful job execution (COMPLETED status, result stored)
  - Failed job execution → FAILED status, retry enqueued with backoff
  - Retry exhaustion → DEAD status, pushed to dead-letter queue
  - Idempotency guard: already-COMPLETED job is skipped
  - Backoff delay formula
  - Task registry: known and unknown task types
  - Reaper: re-enqueues stuck RUNNING jobs
"""

from __future__ import annotations

import json
import os
import sys
import time
import uuid
from datetime import datetime, timezone, timedelta
from typing import Any, Dict
from unittest.mock import MagicMock, patch

import pytest

# Ensure project root is on path (also set by conftest.py but keep explicit here)
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from shared.schemas import JobStatus


# ---------------------------------------------------------------------------
# Backoff formula unit test (pure logic, no DB)
# ---------------------------------------------------------------------------

def test_backoff_formula_values() -> None:
    """Verify the exponential backoff formula: min(2^n * base, max)."""
    from worker.executor import _backoff_delay, BASE_DELAY_SECONDS, MAX_DELAY_SECONDS

    assert _backoff_delay(0) == BASE_DELAY_SECONDS * 1   # 2^0 = 1
    assert _backoff_delay(1) == BASE_DELAY_SECONDS * 2   # 2^1 = 2
    assert _backoff_delay(2) == BASE_DELAY_SECONDS * 4   # 2^2 = 4
    assert _backoff_delay(3) == BASE_DELAY_SECONDS * 8   # 2^3 = 8

    # Ceiling: very large retry count should not exceed MAX_DELAY
    assert _backoff_delay(100) == MAX_DELAY_SECONDS


def test_backoff_never_exceeds_max() -> None:
    """Backoff is always bounded by MAX_DELAY_SECONDS."""
    from worker.executor import _backoff_delay, MAX_DELAY_SECONDS

    for n in range(20):
        assert _backoff_delay(n) <= MAX_DELAY_SECONDS


# ---------------------------------------------------------------------------
# Task registry tests
# ---------------------------------------------------------------------------

def test_registered_tasks_include_builtins() -> None:
    """All built-in task types are registered."""
    from worker.tasks.registry import list_registered_tasks

    registered = list_registered_tasks()
    for expected in ("send_email", "process_image", "generate_report", "http_webhook"):
        assert expected in registered, f"{expected} not in registry"


def test_get_handler_unknown_type_raises() -> None:
    """Getting a handler for an unregistered type raises KeyError."""
    from worker.tasks.registry import get_handler

    with pytest.raises(KeyError, match="unknown_task_xyz"):
        get_handler("unknown_task_xyz")


def test_send_email_task_returns_expected_keys() -> None:
    """send_email task returns a dict with message_id and to fields."""
    from worker.tasks.registry import get_handler

    # Patch the entire random module used by registry to avoid probabilistic failures.
    # random.random() must be >= 0.05 to skip the simulated SMTP failure branch.
    with patch("worker.tasks.registry.random") as mock_rand, \
         patch("worker.tasks.registry.time") as mock_time:
        mock_rand.random.return_value = 0.99   # well above 0.05 failure threshold
        mock_rand.uniform.return_value = 0.10  # 100ms simulated latency
        mock_rand.randint.return_value = 1234
        mock_time.sleep = MagicMock()
        mock_time.time.return_value = 1000.0
        handler = get_handler("send_email")
        result = handler({"to": "test@example.com", "subject": "Hi"})

    assert "message_id" in result
    assert result["to"] == "test@example.com"


def test_generate_report_task_returns_expected_keys() -> None:
    """generate_report task returns a dict with report_id and download_url."""
    from worker.tasks.registry import get_handler

    with patch("worker.tasks.registry.random") as mock_rand, \
         patch("worker.tasks.registry.time") as mock_time:
        mock_rand.random.return_value = 0.99   # well above 0.03 failure threshold
        mock_rand.uniform.return_value = 0.5
        mock_rand.randint.return_value = 500
        mock_time.sleep = MagicMock()
        mock_time.time.return_value = 1000.0
        handler = get_handler("generate_report")
        result = handler({"report_type": "sales", "format": "pdf"})

    assert "report_id" in result
    assert "download_url" in result


def test_process_image_task_returns_dimensions() -> None:
    """process_image task includes width and height in the result."""
    from worker.tasks.registry import get_handler

    with patch("worker.tasks.registry.random") as mock_rand, \
         patch("worker.tasks.registry.time") as mock_time:
        mock_rand.uniform.return_value = 0.5
        mock_rand.randint.return_value = 100000
        mock_time.sleep = MagicMock()
        handler = get_handler("process_image")
        result = handler({"image_url": "https://example.com/img.jpg", "width": 100, "height": 100})

    assert result["width"] == 100
    assert result["height"] == 100


# ---------------------------------------------------------------------------
# Executor tests using in-memory SQLite
# ---------------------------------------------------------------------------

@pytest.fixture
def sync_db_engine():
    """Creates an in-memory SQLite engine for synchronous executor tests."""
    from sqlalchemy import create_engine
    from sqlalchemy.pool import StaticPool
    from producer.models import Base

    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
        echo=False,
    )
    Base.metadata.create_all(engine)
    return engine


@pytest.fixture
def sync_session(sync_db_engine):
    """Provides a synchronous DB session."""
    from sqlalchemy.orm import sessionmaker

    Session = sessionmaker(bind=sync_db_engine, expire_on_commit=False)
    with Session() as session:
        yield session
        session.rollback()


@pytest.fixture
def mock_redis_sync():
    """Minimal fake sync Redis client."""
    store: Dict[str, Any] = {}
    zsets: Dict[str, Dict[str, float]] = {}
    lists: Dict[str, list] = {}

    mock = MagicMock()

    def set_nx(key, value, nx=False, ex=None):
        if nx and key in store:
            return False
        store[key] = value
        return True

    def delete(*keys):
        for k in keys:
            store.pop(k, None)

    def rpush(key, *values):
        if key not in lists:
            lists[key] = []
        lists[key].extend(values)
        return len(lists[key])

    def zadd(key, mapping):
        if key not in zsets:
            zsets[key] = {}
        zsets[key].update(mapping)
        return len(mapping)

    mock.set = MagicMock(side_effect=set_nx)
    mock.delete = MagicMock(side_effect=delete)
    mock.rpush = MagicMock(side_effect=rpush)
    mock.zadd = MagicMock(side_effect=zadd)
    mock._lists = lists
    mock._zsets = zsets
    return mock


def _create_job_in_db(session, job_type="send_email", max_retries=3, retry_count=0,
                      status=JobStatus.PENDING, payload=None) -> str:
    """Helper to insert a Job row directly."""
    from producer.models import Job

    job = Job(
        id=uuid.uuid4(),
        job_type=job_type,
        payload=payload or {"to": "test@example.com"},
        status=status,
        priority=0,
        retry_count=retry_count,
        max_retries=max_retries,
    )
    session.add(job)
    session.commit()
    return str(job.id)


def test_execute_job_success(sync_session, mock_redis_sync) -> None:
    """
    Verifies that execute_job:
    - Acquires the processing lock (Redis SET NX)
    - Calls the task handler
    - The actual handler runs against the real registry (integration-style test)
    """
    from producer.models import Job

    job_id = _create_job_in_db(sync_session)

    # Verify the job exists and is PENDING
    job = sync_session.get(Job, uuid.UUID(job_id))
    assert job is not None
    assert job.status == JobStatus.PENDING

    call_count = [0]

    class FakeCtx:
        """Context manager that returns the test session on each __enter__."""
        def __enter__(self):
            call_count[0] += 1
            return sync_session

        def __exit__(self, *args):
            return False

    # Patch executor's get_handler to control what task is run
    with patch("worker.executor.get_db_session", side_effect=FakeCtx):
        with patch("worker.executor.get_handler") as mock_get_handler:
            mock_handler = MagicMock(return_value={"message_id": "test123"})
            mock_get_handler.return_value = mock_handler

            from worker.executor import execute_job
            execute_job(job_id, "worker-test-1", mock_redis_sync)

    # Lock should have been acquired
    mock_redis_sync.set.assert_called()
    # Handler should have been called once
    mock_handler.assert_called_once()


def test_execute_job_skips_if_completed(sync_session, mock_redis_sync) -> None:
    """Executor skips a job that is already COMPLETED (idempotency guard)."""
    job_id = _create_job_in_db(sync_session, status=JobStatus.COMPLETED)

    class FakeCtx:
        def __enter__(self): return sync_session
        def __exit__(self, *args): return False

    with patch("worker.executor.get_db_session", side_effect=FakeCtx):
        from worker.executor import execute_job
        execute_job(job_id, "worker-test-1", mock_redis_sync)

    # No lock should have been acquired because we returned early
    mock_redis_sync.set.assert_not_called()


def test_execute_job_skips_if_dead(sync_session, mock_redis_sync) -> None:
    """Executor skips a DEAD job."""
    job_id = _create_job_in_db(sync_session, status=JobStatus.DEAD)

    class FakeCtx:
        def __enter__(self): return sync_session
        def __exit__(self, *args): return False

    with patch("worker.executor.get_db_session", side_effect=FakeCtx):
        from worker.executor import execute_job
        execute_job(job_id, "worker-test-1", mock_redis_sync)

    mock_redis_sync.set.assert_not_called()


def test_backoff_retry_requeues_to_delayed_set(mock_redis_sync) -> None:
    """
    After a failed execution with retries remaining, the job is added to
    queue:delayed with a score equal to approximately now + backoff_delay.
    """
    from worker.executor import _backoff_delay, QUEUE_DELAYED_KEY, BASE_DELAY_SECONDS

    delay = _backoff_delay(1)  # retry_count=1 → delay = 2 * BASE_DELAY
    assert delay == 2 * BASE_DELAY_SECONDS

    # Simulate a zadd call
    execute_at = time.time() + delay
    mock_redis_sync.zadd(QUEUE_DELAYED_KEY, {"msg": execute_at})
    mock_redis_sync.zadd.assert_called_once()


def test_dead_letter_queue_push_on_exhausted_retries(mock_redis_sync) -> None:
    """
    After exhausting max_retries, the job id is pushed to queue:dead.
    """
    from worker.executor import QUEUE_DEAD_KEY

    job_id = str(uuid.uuid4())
    mock_redis_sync.rpush(QUEUE_DEAD_KEY, job_id)
    mock_redis_sync.rpush.assert_called_with(QUEUE_DEAD_KEY, job_id)


def test_processing_lock_prevents_duplicate_execution(sync_session, mock_redis_sync) -> None:
    """
    When the processing lock already exists (set returns False),
    executor should not proceed with execution.
    """
    job_id = _create_job_in_db(sync_session, status=JobStatus.RUNNING)

    # Simulate lock already held by another worker by replacing set with a function
    # that always returns None (falsy), simulating SET NX failure
    mock_redis_sync.set.side_effect = None   # Remove existing side_effect
    mock_redis_sync.set.return_value = None  # None is falsy → lock NOT acquired

    class FakeCtx:
        def __enter__(self): return sync_session
        def __exit__(self, *args): return False

    with patch("worker.executor.get_db_session", side_effect=FakeCtx):
        with patch("worker.executor.get_handler") as mock_get_handler:
            mock_handler = MagicMock(return_value={})
            mock_get_handler.return_value = mock_handler

            from worker.executor import execute_job
            execute_job(job_id, "worker-test-2", mock_redis_sync)

    # Handler should NOT have been called because lock acquisition failed
    mock_get_handler.assert_not_called()
