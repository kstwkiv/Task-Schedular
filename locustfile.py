"""
Load test for the Distributed Task Scheduler producer API.

Usage:
    # Headless (CI / quick measurement):
    locust -f locustfile.py --host=http://localhost:8000 \
           --users=50 --spawn-rate=10 --run-time=60s \
           --headless --only-summary

    # Interactive web UI (http://localhost:8089):
    locust -f locustfile.py --host=http://localhost:8000
"""

import random
import uuid

from locust import HttpUser, between, task


TASK_TYPES = [
    {
        "job_type": "send_email",
        "payload": {"to": "loadtest@example.com", "subject": "Load test"},
    },
    {
        "job_type": "process_image",
        "payload": {"image_url": "https://example.com/img.jpg", "width": 800, "height": 600, "format": "jpeg"},
    },
    {
        "job_type": "generate_report",
        "payload": {"report_type": "sales", "start_date": "2024-01-01", "end_date": "2024-12-31", "format": "pdf"},
    },
]


class JobUser(HttpUser):
    """
    Simulates a client that submits jobs and polls for status.
    Weighted so submissions are 5x more frequent than status checks,
    mirroring realistic producer-heavy workloads.
    """

    wait_time = between(0.05, 0.2)   # 50–200ms think time → ~5–20 req/s per user

    def on_start(self) -> None:
        """Seed a small pool of job IDs to use for status polling."""
        self._job_ids: list[str] = []

    @task(5)
    def submit_job(self) -> None:
        """POST /jobs — core throughput metric."""
        spec = random.choice(TASK_TYPES)
        with self.client.post(
            "/jobs",
            json={
                "job_type": spec["job_type"],
                "payload": spec["payload"],
                "priority": random.randint(0, 5),
            },
            catch_response=True,
        ) as resp:
            if resp.status_code == 201:
                job_id = resp.json().get("id")
                if job_id:
                    # Keep a rolling window of 20 IDs for polling
                    self._job_ids.append(job_id)
                    if len(self._job_ids) > 20:
                        self._job_ids.pop(0)
                resp.success()
            else:
                resp.failure(f"POST /jobs returned {resp.status_code}: {resp.text[:200]}")

    @task(2)
    def get_job_status(self) -> None:
        """GET /jobs/{id} — status polling."""
        if not self._job_ids:
            return
        job_id = random.choice(self._job_ids)
        with self.client.get(
            f"/jobs/{job_id}",
            name="/jobs/[id]",   # group all GETs under one label in stats
            catch_response=True,
        ) as resp:
            if resp.status_code in (200, 404):
                resp.success()
            else:
                resp.failure(f"GET /jobs/[id] returned {resp.status_code}")

    @task(1)
    def list_jobs(self) -> None:
        """GET /jobs — paginated listing."""
        page = random.randint(1, 3)
        with self.client.get(
            f"/jobs?page={page}&page_size=20",
            name="/jobs?page=[n]",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                resp.success()
            else:
                resp.failure(f"GET /jobs returned {resp.status_code}")

    @task(1)
    def idempotent_submit(self) -> None:
        """POST /jobs with idempotency_key — verifies deduplication under load."""
        key = f"loadtest-{uuid.uuid4().hex[:8]}"
        body = {
            "job_type": "send_email",
            "payload": {"to": "idem@example.com", "subject": "Idempotency test"},
            "idempotency_key": key,
        }
        # Submit twice with same key — second call must return 200 (not 201)
        self.client.post("/jobs", json=body, name="/jobs (idempotent-1st)")
        with self.client.post(
            "/jobs",
            json=body,
            name="/jobs (idempotent-2nd)",
            catch_response=True,
        ) as resp:
            if resp.status_code == 200:
                resp.success()
            elif resp.status_code == 201:
                resp.failure("Idempotency broken: second call returned 201 instead of 200")
            else:
                resp.failure(f"Unexpected status {resp.status_code}")
