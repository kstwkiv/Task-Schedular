"""
Tests for the producer API.

Covers:
  - Job creation (happy path)
  - Validation errors
  - Status retrieval
  - Paginated job listing with status filter
  - Health check
"""

from __future__ import annotations

import pytest
from httpx import AsyncClient

from tests.conftest import make_job_payload


# ---------------------------------------------------------------------------
# POST /jobs
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_job_success(client: AsyncClient) -> None:
    """A valid job creation request returns 201 with correct fields."""
    body = make_job_payload(
        job_type="send_email",
        payload={"to": "user@example.com", "subject": "Hello"},
        priority=2,
    )
    resp = await client.post("/jobs", json=body)
    assert resp.status_code == 201, resp.text

    data = resp.json()
    assert data["job_type"] == "send_email"
    assert data["status"] == "PENDING"
    assert data["priority"] == 2
    assert data["retry_count"] == 0
    assert "id" in data
    assert "created_at" in data


@pytest.mark.asyncio
async def test_create_job_invalid_job_type(client: AsyncClient) -> None:
    """Job types with uppercase or spaces are rejected with 422."""
    body = make_job_payload(job_type="SendEmail")  # uppercase not allowed
    resp = await client.post("/jobs", json=body)
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_create_job_invalid_priority(client: AsyncClient) -> None:
    """Priority outside [0, 10] is rejected."""
    body = make_job_payload(priority=99)
    resp = await client.post("/jobs", json=body)
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_create_job_missing_job_type(client: AsyncClient) -> None:
    """Omitting job_type returns 422."""
    resp = await client.post("/jobs", json={"payload": {}})
    assert resp.status_code == 422


@pytest.mark.asyncio
async def test_create_job_empty_payload_allowed(client: AsyncClient) -> None:
    """Empty payload is allowed (defaults to {})."""
    body = {"job_type": "generate_report"}
    resp = await client.post("/jobs", json=body)
    assert resp.status_code == 201
    assert resp.json()["payload"] == {}


# ---------------------------------------------------------------------------
# GET /jobs/{job_id}
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_get_job_by_id(client: AsyncClient) -> None:
    """Creating a job and fetching it by ID returns the same job."""
    body = make_job_payload()
    create_resp = await client.post("/jobs", json=body)
    assert create_resp.status_code == 201
    job_id = create_resp.json()["id"]

    get_resp = await client.get(f"/jobs/{job_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["id"] == job_id


@pytest.mark.asyncio
async def test_get_job_not_found(client: AsyncClient) -> None:
    """Fetching a non-existent job ID returns 404."""
    import uuid

    fake_id = str(uuid.uuid4())
    resp = await client.get(f"/jobs/{fake_id}")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_get_job_invalid_uuid(client: AsyncClient) -> None:
    """A malformed job ID returns 422."""
    resp = await client.get("/jobs/not-a-uuid")
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# GET /jobs (list + pagination)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_list_jobs_returns_created_jobs(client: AsyncClient) -> None:
    """Listed jobs include previously created jobs."""
    for i in range(3):
        await client.post("/jobs", json=make_job_payload(job_type=f"send_email"))

    resp = await client.get("/jobs")
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] >= 3
    assert "items" in data
    assert "page" in data
    assert "has_next" in data


@pytest.mark.asyncio
async def test_list_jobs_status_filter(client: AsyncClient) -> None:
    """Filtering by status=PENDING returns only PENDING jobs."""
    resp = await client.get("/jobs?status=PENDING")
    assert resp.status_code == 200
    data = resp.json()
    for item in data["items"]:
        assert item["status"] == "PENDING"


@pytest.mark.asyncio
async def test_list_jobs_pagination(client: AsyncClient) -> None:
    """page_size=1 returns a single item and has_next=True if more exist."""
    # Ensure at least 2 jobs exist
    for _ in range(2):
        await client.post("/jobs", json=make_job_payload())

    resp = await client.get("/jobs?page=1&page_size=1")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["items"]) == 1
    # If total > 1, has_next should be True
    if data["total"] > 1:
        assert data["has_next"] is True


@pytest.mark.asyncio
async def test_list_jobs_invalid_page(client: AsyncClient) -> None:
    """page=0 is rejected with 422."""
    resp = await client.get("/jobs?page=0")
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# GET /health
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_health_check_ok(client: AsyncClient) -> None:
    """Health endpoint returns 200 when dependencies are available."""
    resp = await client.get("/health")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


# ---------------------------------------------------------------------------
# Job fields
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_create_job_default_max_retries(client: AsyncClient) -> None:
    """Default max_retries is 3."""
    resp = await client.post("/jobs", json={"job_type": "send_email"})
    assert resp.status_code == 201
    assert resp.json()["max_retries"] == 3


@pytest.mark.asyncio
async def test_create_job_custom_max_retries(client: AsyncClient) -> None:
    """Custom max_retries is persisted."""
    body = make_job_payload(max_retries=5)
    resp = await client.post("/jobs", json=body)
    assert resp.status_code == 201
    assert resp.json()["max_retries"] == 5


@pytest.mark.asyncio
async def test_create_job_response_has_no_result(client: AsyncClient) -> None:
    """A freshly created job has null result and null error_message."""
    resp = await client.post("/jobs", json=make_job_payload())
    assert resp.status_code == 201
    data = resp.json()
    assert data["result"] is None
    assert data["error_message"] is None
    assert data["completed_at"] is None
    assert data["started_at"] is None
