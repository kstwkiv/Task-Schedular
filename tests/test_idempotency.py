"""
Idempotency tests.

Verifies that:
  1. Sending the same idempotency_key twice returns the same job (no duplicate created)
  2. A different idempotency_key creates a new job
  3. Jobs without an idempotency_key are always created fresh (no deduplication)
  4. Idempotency is scoped per-key (different keys → different jobs)
"""

from __future__ import annotations

import uuid

import pytest
from httpx import AsyncClient

from tests.conftest import make_job_payload


@pytest.mark.asyncio
async def test_idempotent_creation_returns_same_job(client: AsyncClient) -> None:
    """Two POSTs with the same idempotency_key return the identical job ID."""
    key = f"idem-{uuid.uuid4()}"
    body = make_job_payload(
        job_type="send_email",
        idempotency_key=key,
        payload={"to": "alice@example.com", "subject": "First"},
    )

    resp1 = await client.post("/jobs", json=body)
    assert resp1.status_code == 201, resp1.text
    job_id_1 = resp1.json()["id"]

    # Second request with identical idempotency_key
    resp2 = await client.post("/jobs", json=body)
    # Should succeed (200 or 201) and return the SAME job
    assert resp2.status_code in (200, 201), resp2.text
    job_id_2 = resp2.json()["id"]

    assert job_id_1 == job_id_2, (
        f"Expected same job ID on duplicate request. Got {job_id_1} vs {job_id_2}"
    )


@pytest.mark.asyncio
async def test_idempotent_creation_does_not_duplicate(client: AsyncClient) -> None:
    """Multiple requests with the same key result in exactly one job record."""
    key = f"idem-{uuid.uuid4()}"
    body = make_job_payload(idempotency_key=key)

    for _ in range(5):
        resp = await client.post("/jobs", json=body)
        assert resp.status_code in (200, 201)

    # Verify only one job with this key exists by checking the list
    list_resp = await client.get("/jobs?status=PENDING")
    assert list_resp.status_code == 200

    all_jobs = list_resp.json()["items"]
    jobs_with_key = [j for j in all_jobs if j.get("idempotency_key") == key]
    assert len(jobs_with_key) == 1, (
        f"Expected exactly 1 job with idempotency_key={key}, got {len(jobs_with_key)}"
    )


@pytest.mark.asyncio
async def test_different_idempotency_keys_create_different_jobs(client: AsyncClient) -> None:
    """Different idempotency keys produce independent jobs."""
    key_a = f"idem-a-{uuid.uuid4()}"
    key_b = f"idem-b-{uuid.uuid4()}"

    resp_a = await client.post("/jobs", json=make_job_payload(idempotency_key=key_a))
    resp_b = await client.post("/jobs", json=make_job_payload(idempotency_key=key_b))

    assert resp_a.status_code == 201
    assert resp_b.status_code == 201
    assert resp_a.json()["id"] != resp_b.json()["id"]


@pytest.mark.asyncio
async def test_no_idempotency_key_always_creates_new_job(client: AsyncClient) -> None:
    """Without an idempotency_key, each POST creates a fresh job."""
    body = make_job_payload(idempotency_key=None)

    resp1 = await client.post("/jobs", json=body)
    resp2 = await client.post("/jobs", json=body)

    assert resp1.status_code == 201
    assert resp2.status_code == 201
    assert resp1.json()["id"] != resp2.json()["id"]


@pytest.mark.asyncio
async def test_idempotent_job_returns_original_payload(client: AsyncClient) -> None:
    """
    A duplicate request with the same idempotency_key returns the ORIGINAL job,
    including original payload — the second request's payload is ignored.
    """
    key = f"idem-{uuid.uuid4()}"

    original_payload = {"to": "original@example.com", "subject": "Original"}
    second_payload = {"to": "different@example.com", "subject": "Different"}

    first_body = make_job_payload(
        job_type="send_email",
        idempotency_key=key,
        payload=original_payload,
    )
    second_body = make_job_payload(
        job_type="send_email",
        idempotency_key=key,
        payload=second_payload,
    )

    resp1 = await client.post("/jobs", json=first_body)
    assert resp1.status_code == 201
    original_id = resp1.json()["id"]

    resp2 = await client.post("/jobs", json=second_body)
    assert resp2.status_code in (200, 201)

    # Should return the original job unchanged
    assert resp2.json()["id"] == original_id
    assert resp2.json()["payload"]["to"] == "original@example.com"


@pytest.mark.asyncio
async def test_idempotent_key_max_length_accepted(client: AsyncClient) -> None:
    """An idempotency_key up to 255 characters is accepted."""
    key = "x" * 255
    body = make_job_payload(idempotency_key=key)
    resp = await client.post("/jobs", json=body)
    assert resp.status_code == 201


@pytest.mark.asyncio
async def test_idempotent_key_too_long_rejected(client: AsyncClient) -> None:
    """An idempotency_key exceeding 255 characters is rejected."""
    key = "x" * 256
    body = make_job_payload(idempotency_key=key)
    resp = await client.post("/jobs", json=body)
    assert resp.status_code == 422
