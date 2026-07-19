"""
Dashboard service — lightweight FastAPI app providing aggregate statistics
and a recent-jobs feed.  Also serves a minimal HTML page for quick visual inspection.

Endpoints:
  GET /dashboard/stats   — aggregate stats (counts by status, avg time, failure rate)
  GET /dashboard/recent  — last 20 jobs
  GET /dashboard/        — minimal HTML dashboard page
  GET /health            — health check
"""

from __future__ import annotations

import json
import logging
import math
import os
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import redis.asyncio as aioredis
from fastapi import FastAPI, Depends
from fastapi.responses import HTMLResponse
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

# Reuse producer's database and models (all services share the Postgres schema)
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from producer.database import get_db
from producer.models import Job
from producer.queue import QUEUE_DEAD_KEY, close_redis, get_redis
from shared.schemas import DashboardStats, JobStatus, RecentJob


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log_obj = {
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "timestamp": self.formatTime(record, self.datefmt),
        }
        return json.dumps(log_obj, default=str)


def configure_logging() -> None:
    log_level = os.getenv("LOG_LEVEL", "INFO").upper()
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(log_level)


configure_logging()
logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(
    title="Task Scheduler Dashboard",
    description="Aggregate statistics and monitoring for the distributed task scheduler.",
    version="1.0.0",
)


@app.on_event("startup")
async def on_startup() -> None:
    redis = await get_redis()
    await redis.ping()
    logger.info("dashboard_ready")


@app.on_event("shutdown")
async def on_shutdown() -> None:
    await close_redis()


# ---------------------------------------------------------------------------
# GET /health
# ---------------------------------------------------------------------------

@app.get("/health")
async def health(db: AsyncSession = Depends(get_db)) -> dict:
    await db.execute(text("SELECT 1"))
    redis = await get_redis()
    await redis.ping()
    return {"status": "ok"}


# ---------------------------------------------------------------------------
# GET /dashboard/stats
# ---------------------------------------------------------------------------

@app.get("/dashboard/stats", response_model=DashboardStats)
async def dashboard_stats(
    db: AsyncSession = Depends(get_db),
) -> DashboardStats:
    """
    Returns aggregate job statistics:
    - count per status
    - average processing time (completed_at - started_at) for COMPLETED jobs
    - failure rate = (FAILED + DEAD) / total * 100
    - dead-letter queue size from Redis
    """
    # Count by status
    rows = await db.execute(
        select(Job.status, func.count(Job.id).label("cnt")).group_by(Job.status)
    )
    by_status: Dict[str, int] = {status.value: 0 for status in JobStatus}
    total = 0
    for row in rows:
        by_status[row.status.value] = row.cnt
        total += row.cnt

    # Average processing time for completed jobs (seconds)
    avg_time_result = await db.execute(
        select(
            func.avg(
                func.extract("epoch", Job.completed_at) -
                func.extract("epoch", Job.started_at)
            )
        ).where(
            Job.status == JobStatus.COMPLETED,
            Job.started_at.isnot(None),
            Job.completed_at.isnot(None),
        )
    )
    avg_processing_time: Optional[float] = avg_time_result.scalar_one_or_none()
    if avg_processing_time is not None:
        avg_processing_time = round(float(avg_processing_time), 3)

    # Failure rate
    failed_count = by_status.get("FAILED", 0) + by_status.get("DEAD", 0)
    failure_rate = round((failed_count / total * 100) if total > 0 else 0.0, 2)

    # Dead-letter queue size from Redis
    redis = await get_redis()
    dead_queue_size = await redis.llen(QUEUE_DEAD_KEY)

    return DashboardStats(
        total_jobs=total,
        by_status=by_status,
        avg_processing_time_seconds=avg_processing_time,
        failure_rate_percent=failure_rate,
        dead_letter_queue_size=dead_queue_size,
    )


# ---------------------------------------------------------------------------
# GET /dashboard/recent
# ---------------------------------------------------------------------------

@app.get("/dashboard/recent", response_model=List[RecentJob])
async def dashboard_recent(
    db: AsyncSession = Depends(get_db),
) -> List[RecentJob]:
    """Returns the 20 most recently created jobs."""
    result = await db.execute(
        select(Job).order_by(Job.created_at.desc()).limit(20)
    )
    jobs = result.scalars().all()
    return [RecentJob.model_validate(j) for j in jobs]


# ---------------------------------------------------------------------------
# GET /dashboard/  — minimal HTML page
# ---------------------------------------------------------------------------

@app.get("/dashboard/", response_class=HTMLResponse, include_in_schema=False)
async def dashboard_html() -> HTMLResponse:
    """
    Lightweight HTML dashboard.  Fetches /dashboard/stats and /dashboard/recent
    via JavaScript and renders them as a simple table.  No external dependencies.
    """
    html = """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Task Scheduler Dashboard</title>
  <style>
    body { font-family: system-ui, sans-serif; margin: 2rem; background: #f8fafc; color: #1e293b; }
    h1 { font-size: 1.5rem; margin-bottom: 1rem; }
    .cards { display: flex; gap: 1rem; flex-wrap: wrap; margin-bottom: 2rem; }
    .card { background: white; border: 1px solid #e2e8f0; border-radius: 8px; padding: 1rem 1.5rem; min-width: 140px; }
    .card .label { font-size: 0.75rem; text-transform: uppercase; color: #64748b; }
    .card .value { font-size: 1.8rem; font-weight: 700; margin-top: 0.25rem; }
    .PENDING { color: #f59e0b; }
    .RUNNING { color: #3b82f6; }
    .COMPLETED { color: #10b981; }
    .FAILED { color: #ef4444; }
    .DEAD { color: #7c3aed; }
    table { width: 100%; border-collapse: collapse; background: white; border-radius: 8px; overflow: hidden; box-shadow: 0 1px 3px rgba(0,0,0,.1); }
    th { background: #f1f5f9; text-align: left; padding: 0.6rem 1rem; font-size: 0.75rem; text-transform: uppercase; color: #475569; }
    td { padding: 0.6rem 1rem; border-top: 1px solid #f1f5f9; font-size: 0.85rem; }
    .badge { display: inline-block; padding: 0.15rem 0.5rem; border-radius: 9999px; font-size: 0.7rem; font-weight: 600; background: #f1f5f9; }
    .refresh { float: right; font-size: 0.8rem; color: #64748b; }
  </style>
</head>
<body>
  <h1>Task Scheduler Dashboard <span class="refresh" id="ts"></span></h1>
  <div id="cards" class="cards">Loading...</div>
  <h2 style="font-size:1rem;margin-bottom:.5rem;">Recent Jobs (last 20)</h2>
  <table>
    <thead><tr><th>ID</th><th>Type</th><th>Status</th><th>Priority</th><th>Retries</th><th>Worker</th><th>Created</th></tr></thead>
    <tbody id="tbody">...</tbody>
  </table>
  <script>
    async function load() {
      const [stats, recent] = await Promise.all([
        fetch('/dashboard/stats').then(r => r.json()),
        fetch('/dashboard/recent').then(r => r.json()),
      ]);
      document.getElementById('ts').textContent = 'Updated: ' + new Date().toLocaleTimeString();

      // Cards
      const statuses = ['PENDING','RUNNING','COMPLETED','FAILED','DEAD'];
      document.getElementById('cards').innerHTML =
        statuses.map(s => `<div class="card"><div class="label">${s}</div><div class="value ${s}">${stats.by_status[s] ?? 0}</div></div>`).join('') +
        `<div class="card"><div class="label">Failure Rate</div><div class="value">${stats.failure_rate_percent}%</div></div>` +
        `<div class="card"><div class="label">Avg Time (s)</div><div class="value">${stats.avg_processing_time_seconds ?? 'N/A'}</div></div>` +
        `<div class="card"><div class="label">Dead Queue</div><div class="value">${stats.dead_letter_queue_size}</div></div>`;

      // Table
      document.getElementById('tbody').innerHTML = recent.map(j =>
        `<tr>
          <td style="font-size:.7rem;font-family:monospace">${j.id.slice(0,8)}…</td>
          <td>${j.job_type}</td>
          <td><span class="badge ${j.status}">${j.status}</span></td>
          <td>${j.priority}</td>
          <td>${j.retry_count}</td>
          <td style="font-size:.7rem">${j.worker_id ?? '—'}</td>
          <td style="font-size:.75rem">${new Date(j.created_at).toLocaleString()}</td>
        </tr>`
      ).join('');
    }
    load();
    setInterval(load, 5000);
  </script>
</body>
</html>"""
    return HTMLResponse(content=html)
