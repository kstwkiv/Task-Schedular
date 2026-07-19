# Distributed Task Scheduler / Job Queue

A production-quality distributed task scheduler built with **FastAPI**, **Redis**, **PostgreSQL**, and **Docker Compose**. Supports at-least-once delivery, exponential backoff retries, idempotent job submission, delayed execution, and a live monitoring dashboard.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                          CLIENT (curl / app)                         │
└───────────────────────────────┬─────────────────────────────────────┘
                                │ HTTP REST
                                ▼
┌─────────────────────────────────────────────────────────────────────┐
│                     PRODUCER  (FastAPI :8000)                        │
│                                                                      │
│   POST /jobs ──► validate ──► INSERT Postgres (PENDING)             │
│                            ──► RPUSH  Redis queue:jobs               │
│                                                                      │
│   GET  /jobs/{id}  ──► SELECT Postgres                               │
│   GET  /jobs       ──► SELECT Postgres (paginated, filterable)       │
│   GET  /health     ──► ping Postgres + Redis                         │
└──────────────────────┬──────────────────────────────────────────────┘
                       │
          ┌────────────┼─────────────────────────────────┐
          │            │                                  │
          ▼            ▼                                  ▼
   ┌──────────┐  ┌──────────────────────────────────────────────────┐
   │PostgreSQL│  │                  REDIS                            │
   │          │  │                                                   │
   │  jobs    │  │  queue:jobs    LIST  (RPUSH/BLPOP)               │
   │  table   │  │  queue:delayed ZSET  (score=execute_at)          │
   └────┬─────┘  │  queue:dead    LIST  (dead-letter)               │
        │        │  processing:{id} STR  (lock, TTL=120s)           │
        │        └──────────────────────┬────────────────────────────┘
        │                               │
        │        ┌──────────────────────┼────────────────────────────┐
        │        │                      │                             │
        │        ▼                      ▼                             ▼
        │  ┌──────────────────────────────────────────────────────────┐
        │  │              WORKER POOL  (N replicas)                    │
        │  │                                                           │
        └──┤  Main Thread  ──► BLPOP queue:jobs ──► execute_job()    │
           │                       ┌──► acquire lock (SET NX EX)     │
           │                       ├──► mark RUNNING in Postgres      │
           │                       ├──► run task handler              │
           │                       ├──► on success: COMPLETED         │
           │                       └──► on failure: retry/DEAD        │
           │                                                           │
           │  Promoter Thread ──► every 1s: ZRANGEBYSCORE →           │
           │                      move due delayed jobs to queue:jobs  │
           │                                                           │
           │  Reaper Thread   ──► every 30s: find RUNNING jobs        │
           │                      stuck > 60s (lock expired) →        │
           │                      re-enqueue (at-least-once delivery) │
           └──────────────────────────────────────────────────────────┘
                                       │
                                       ▼
                        ┌──────────────────────────────┐
                        │  DASHBOARD  (FastAPI :8001)   │
                        │                               │
                        │  GET /dashboard/stats         │
                        │  GET /dashboard/recent        │
                        │  GET /dashboard/  (HTML UI)   │
                        └──────────────────────────────┘
```

---

## Quick Start

### Prerequisites
- Docker 24+ and Docker Compose v2+

### Run with default 3 workers
```bash
cd task-scheduler
cp .env.example .env
docker compose up --build
```

### Scale to 5 workers
```bash
docker compose up --build --scale worker=5
```

### Submit a job
```bash
curl -X POST http://localhost:8000/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "job_type": "send_email",
    "payload": {"to": "alice@example.com", "subject": "Hello"},
    "priority": 3
  }'
```

### Check job status
```bash
curl http://localhost:8000/jobs/<job_id>
```

### Open dashboard
```
http://localhost:8001/dashboard/
```

### Interactive API docs
```
http://localhost:8000/docs
```

---

## API Reference

### Producer API (`http://localhost:8000`)

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/jobs` | Submit a new job |
| `GET` | `/jobs/{job_id}` | Get job by UUID |
| `GET` | `/jobs` | List jobs (paginated, filterable by `?status=`) |
| `GET` | `/health` | Liveness/readiness check |

#### POST /jobs — Request Body

| Field | Type | Required | Default | Description |
|-------|------|----------|---------|-------------|
| `job_type` | string | ✅ | — | Registered task type (`send_email`, `process_image`, `generate_report`, `http_webhook`) |
| `payload` | object | ❌ | `{}` | Arbitrary input forwarded to the task handler |
| `idempotency_key` | string | ❌ | null | Deduplication key; duplicate key returns existing job (HTTP 200) |
| `priority` | int (0-10) | ❌ | 0 | Higher = more important |
| `max_retries` | int (0-10) | ❌ | 3 | Maximum retry attempts before DEAD |

#### GET /jobs — Query Parameters

| Param | Type | Description |
|-------|------|-------------|
| `status` | enum | Filter: `PENDING`, `RUNNING`, `COMPLETED`, `FAILED`, `DEAD` |
| `page` | int | Page number (1-indexed) |
| `page_size` | int (1-100) | Items per page |

### Dashboard API (`http://localhost:8001`)

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/dashboard/stats` | Aggregate counts, avg time, failure rate |
| `GET` | `/dashboard/recent` | Last 20 jobs |
| `GET` | `/dashboard/` | HTML monitoring page (auto-refreshes every 5s) |

---

## Built-in Task Types

| Task Type | Simulated Work | Expected Payload Keys |
|-----------|---------------|----------------------|
| `send_email` | SMTP delivery (50–300ms) | `to`, `subject`, `body` |
| `process_image` | Image resize (200ms–2s) | `image_url`, `width`, `height`, `format` |
| `generate_report` | PDF/CSV generation (500ms–3s) | `report_type`, `start_date`, `end_date`, `format` |
| `http_webhook` | HTTP POST to external URL | `url`, `body`, `headers`, `timeout` |

---

## Design Decisions

### Why BLPOP instead of polling?

`BLPOP` is a **blocking pop** — the worker connection blocks at the Redis server until an item is available, then Redis returns it atomically. This has three advantages over polling:

1. **Zero latency**: the item is delivered in the same network round-trip that made it available, vs. polling which adds up to `poll_interval` latency.
2. **No busy-waiting**: blocked workers consume no CPU. Polling loops with `time.sleep(1)` waste both CPU and network capacity.
3. **No lost messages**: the pop is atomic. If two workers call BLPOP simultaneously, Redis guarantees exactly one receives the item.

### At-Least-Once Delivery Guarantee

A job can be processed at least once through two mechanisms:

1. **Processing lock with TTL**: when a worker picks up a job, it sets `processing:{job_id}` in Redis with a 120-second TTL. If the worker crashes, the lock expires automatically.

2. **Reaper thread**: every 30 seconds, the reaper queries Postgres for jobs in `RUNNING` state with `started_at` older than 60 seconds. For each such job, it checks whether the Redis lock is still present. If the lock has expired (worker crashed), it resets the job to `PENDING` and re-enqueues it.

This guarantees a crashed job is recovered within `STUCK_JOB_THRESHOLD + REAPER_INTERVAL` = 90 seconds maximum.

**Trade-off**: at-least-once means a job _could_ execute twice (once before the crash, once after recovery). Task handlers should be idempotent where possible (e.g., use database `INSERT OR IGNORE`, check for existing records before mutating state).

### Idempotency Implementation

When `idempotency_key` is provided:

1. Producer queries `jobs` table: `SELECT * FROM jobs WHERE idempotency_key = $1`
2. If found → return existing job (HTTP 200), skip DB insert and Redis enqueue
3. If not found → insert new job with `idempotency_key`, then enqueue

The `idempotency_key` column has a `UNIQUE` constraint in Postgres, so even in a race condition where two concurrent requests both pass the SELECT check, only one INSERT will succeed; the other will receive a unique violation which the application can catch and handle by returning the existing record.

Worker-side: before executing, the executor re-reads the job from Postgres. If `status == COMPLETED`, it skips execution. This protects against the reaper re-enqueueing a job that already completed.

### Exponential Backoff Formula

```
delay = min(2^retry_count × BASE_DELAY_SECONDS, MAX_DELAY_SECONDS)
```

| retry_count | BASE=5s delay | Capped at MAX=300s |
|-------------|---------------|---------------------|
| 0 (first retry) | 5s | 5s |
| 1 | 10s | 10s |
| 2 | 20s | 20s |
| 3 | 40s | 40s |
| 4 | 80s | 80s |
| 5 | 160s | 160s |
| 6 | 320s → capped | 300s |

Delayed jobs are stored in the `queue:delayed` Redis sorted set with `score = unix_timestamp_of_execute_at`. The promoter thread moves due jobs to `queue:jobs` every second.

### Priority

Priority is an integer 0–10 stored in the job record and the queue message. In the current implementation, all jobs share a single Redis list. Higher-priority jobs can be implemented by:
- Using separate priority-keyed lists (`queue:jobs:high`, `queue:jobs:low`) with workers calling BLPOP on multiple keys in priority order
- Or sorting jobs at dequeue time via a sorted set scored by `(priority DESC, created_at ASC)`

The current design intentionally keeps queue logic simple; priority metadata is stored and surfaced in the API for future extension.

---

## Running Tests

### Install test dependencies
```bash
pip install -r tests/requirements.txt
pip install -r producer/requirements.txt
pip install -r worker/requirements.txt
```

### Run all unit tests
```bash
cd task-scheduler
pytest tests/ -v
```

### Run a specific test file
```bash
pytest tests/test_idempotency.py -v
pytest tests/test_worker.py -v
pytest tests/test_producer.py -v
```

### Skip integration tests (default behavior)
```bash
pytest tests/ -v -m "not integration"
```

---

## Load Testing

### Using wrk (install: `brew install wrk` / `apt install wrk`)
```bash
# Warm up
wrk -t2 -c10 -d10s http://localhost:8000/health

# Sustained job submission (POST /jobs)
wrk -t4 -c50 -d30s -s - http://localhost:8000/jobs << 'EOF'
wrk.method = "POST"
wrk.headers["Content-Type"] = "application/json"
wrk.body = '{"job_type":"send_email","payload":{"to":"test@example.com","subject":"Load test"}}'
EOF
```

### Using locust (install: `pip install locust`)
```python
# locustfile.py
from locust import HttpUser, task, between

class JobUser(HttpUser):
    wait_time = between(0.1, 0.5)

    @task(5)
    def submit_job(self):
        self.client.post("/jobs", json={
            "job_type": "send_email",
            "payload": {"to": "loadtest@example.com", "subject": "Test"}
        })

    @task(1)
    def list_jobs(self):
        self.client.get("/jobs?page=1&page_size=20")
```
```bash
locust -f locustfile.py --host=http://localhost:8000 --users=100 --spawn-rate=10
```

---

## Failure Scenario Walkthrough

### Scenario: Worker crashes mid-execution

1. Worker W1 dequeues job `abc-123` via BLPOP → job removed from `queue:jobs`
2. W1 sets `processing:abc-123` in Redis with TTL=120s
3. W1 updates job status to `RUNNING` in Postgres
4. **W1 process is killed** (OOM kill, node failure, etc.)
5. `processing:abc-123` key expires after 120s
6. Reaper thread (on W2 or W3) runs after ≤30s, finds `abc-123` in RUNNING state with `started_at` > 60s ago
7. Reaper checks: `EXISTS processing:abc-123` → returns 0 (expired)
8. Reaper resets status to `PENDING` and calls `RPUSH queue:jobs abc-123`
9. W2 picks up the job and executes it normally

**Recovery time**: between 60s (stuck threshold) and 90s (threshold + reaper interval)

### Scenario: Redis goes down temporarily

1. Producer fails to `RPUSH` → returns 500 to the client
2. Client retries with the same `idempotency_key` → job record already in Postgres
3. Once Redis recovers, a separate reconciliation script (or manual re-enqueue) can push pending Postgres jobs back to the queue:
   ```bash
   # Manual recovery: re-enqueue all PENDING jobs that aren't in Redis
   curl -X POST http://localhost:8000/jobs/requeue-pending
   ```

### Scenario: Poison message (job handler always fails)

1. Job fails → `retry_count` increments, re-enqueued to `queue:delayed` with backoff
2. After `max_retries` exhausted → status set to `DEAD`, `job_id` pushed to `queue:dead`
3. Dead-letter queue is a simple Redis list that can be inspected:
   ```bash
   redis-cli LRANGE queue:dead 0 -1
   ```
4. Dashboard shows `dead_letter_queue_size` count; jobs can be manually re-submitted after fixing the handler

---

## Project Structure

```
task-scheduler/
├── docker-compose.yml          # Orchestrates all 5 services
├── .env.example                # Environment variable template
├── migrations/
│   └── init.sql                # Postgres schema (auto-applied on first start)
├── shared/
│   └── schemas.py              # Pydantic schemas shared by producer + dashboard
├── producer/                   # FastAPI job submission API
│   ├── main.py                 # App entry point + lifecycle hooks
│   ├── models.py               # SQLAlchemy ORM model
│   ├── database.py             # Async engine + session factory
│   ├── queue.py                # Redis enqueue helpers
│   └── routers/
│       ├── jobs.py             # POST/GET /jobs endpoints
│       └── health.py           # GET /health
├── worker/                     # Job processor
│   ├── worker.py               # Main loop + promoter + reaper threads
│   ├── executor.py             # Job execution lifecycle
│   ├── database.py             # Sync SQLAlchemy for worker threads
│   └── tasks/
│       └── registry.py         # Task type registry + built-in handlers
├── dashboard/
│   └── main.py                 # Stats API + HTML monitoring page
└── tests/
    ├── conftest.py             # Shared fixtures (SQLite, fakeredis, test client)
    ├── test_producer.py        # Producer API tests
    ├── test_worker.py          # Executor + registry unit tests
    └── test_idempotency.py     # Deduplication contract tests
```

---

## Environment Variables Reference

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_USER` | `scheduler` | Postgres username |
| `POSTGRES_PASSWORD` | `scheduler_pass` | Postgres password |
| `POSTGRES_DB` | `scheduler` | Database name |
| `POSTGRES_HOST` | `postgres` | Postgres hostname |
| `REDIS_HOST` | `redis` | Redis hostname |
| `RETRY_BASE_DELAY_SECONDS` | `5` | Base delay for backoff formula |
| `RETRY_MAX_DELAY_SECONDS` | `300` | Maximum backoff delay (5 min) |
| `PROCESSING_TTL_SECONDS` | `120` | Processing lock TTL |
| `REAPER_INTERVAL_SECONDS` | `30` | How often reaper scans for stuck jobs |
| `STUCK_JOB_THRESHOLD_SECONDS` | `60` | Age before a RUNNING job is considered stuck |
| `LOG_LEVEL` | `INFO` | Logging verbosity (`DEBUG`, `INFO`, `WARNING`, `ERROR`) |
| `DB_POOL_SIZE` | `10` | SQLAlchemy connection pool size |
| `DB_MAX_OVERFLOW` | `20` | Max connections above pool_size |
