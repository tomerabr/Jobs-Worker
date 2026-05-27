# Distributed Job Processing System

A production-ready background job queue backed by **PostgreSQL** (durable state) and **Redis** (priority queue, distributed locks, heartbeats). Jobs are submitted via a REST API, processed by horizontally-scalable workers, and recovered automatically after worker crashes.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Prerequisites](#prerequisites)
- [Running the Project](#running-the-project)
- [Running Tests](#running-tests)
- [API Reference & Example Requests](#api-reference--example-requests)
- [Configuration Reference](#configuration-reference)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                        Clients                          │
└───────────────────────────┬─────────────────────────────┘
                            │ HTTP
                            ▼
┌─────────────────────────────────────────────────────────┐
│                    FastAPI (src/api/)                    │
│  POST /jobs   GET /jobs/:id   /cancel   /retry          │
│  GET  /jobs   GET /health                               │
└──────────┬──────────────────────────┬───────────────────┘
           │ INSERT job row           │ ZADD jobs:queue
           │ + JobLog entry           │  or jobs:scheduled
           ▼                          ▼
┌──────────────────┐       ┌──────────────────────────────┐
│   PostgreSQL     │       │           Redis              │
│                  │◄─────►│                              │
│  jobs            │       │  jobs:queue      (ZSET)      │
│  job_logs        │       │  jobs:scheduled  (ZSET)      │
│  job_results     │       │  jobs:lock:{id}  (string+TTL)│
└──────────────────┘       │  jobs:cancel:{id}(string+TTL)│
           ▲               │  jobs:idem:{key} (string+TTL)│
           │               │  worker:{id}:heartbeat       │
           │               └──────────────────────────────┘
           │                          ▲
           │                          │
┌──────────┴──────────────────────────┴───────────────────┐
│               Worker process (src/worker/)               │
│                                                          │
│  ┌─────────────────────────────────────────────────┐    │
│  │  Poll loop × N  (worker_concurrency, default 4) │    │
│  │  1. ZPOPMIN + SET NX lock (Lua, atomic)         │    │
│  │  2. UPDATE jobs SET status='processing'         │    │
│  │  3. asyncio.wait_for(handler, timeout_seconds)  │    │
│  │  4. Persist result / retry / fail               │    │
│  └─────────────────────────────────────────────────┘    │
│                                                          │
│  Background tasks (one per worker process):             │
│  • Heartbeat  — Redis SET every 15 s                    │
│  • Reaper     — reclaims stale 'processing' jobs        │
│  • Scheduler  — promotes due jobs:scheduled → queue     │
└──────────────────────────────────────────────────────────┘
```

### Job lifecycle

```
submitted ──► scheduled ──► pending ──► processing ──► completed
                                  ▲          │
                                  │  retry   ▼
                                  └──────── failed
                                            │  (or)
                                            ▼
                                        cancelled
```

| State | Meaning |
|---|---|
| `scheduled` | Has a future `scheduled_at`; waits in `jobs:scheduled` ZSET |
| `pending` | Ready to run; lives in `jobs:queue` ZSET |
| `processing` | Claimed by a worker; lock held in Redis |
| `completed` | Handler returned successfully |
| `failed` | All retries exhausted or max_retries=0 |
| `cancelled` | Cancelled via API or cancel signal |

### Priority queue scoring

```
score = -(priority × 10¹²) + enqueue_timestamp_ms
```

`ZPOPMIN` always dequeues the lowest score: higher priority wins, and within the same priority jobs are FIFO. The multiplier `10¹²` keeps tiers fully separated regardless of timestamp magnitude.

### Crash recovery

Each worker writes a heartbeat to Redis every **15 s** (TTL 45 s). The reaper scans Postgres every **30 s** for jobs whose `worker_heartbeat_at` is older than 45 s and re-enqueues or permanently fails them. Worst-case recovery time: **≤ 75 s**.

### Source layout

```
src/
├── api/
│   ├── main.py        # FastAPI app, lifespan, exception handlers, /health
│   ├── routes.py      # Job CRUD endpoints
│   └── schemas.py     # Pydantic request/response models
├── core/
│   ├── config.py      # Settings (pydantic-settings, env-var driven)
│   └── redis.py       # Connection pool, Lua scripts, queue helpers
├── db/
│   ├── database.py    # SQLAlchemy async engine + session factory
│   └── models.py      # ORM models: Job, JobLog, JobResult
└── worker/
    ├── main.py        # Entry point, signal handling, asyncio.gather
    ├── processor.py   # JobProcessor: claim → dispatch → persist
    ├── tasks.py       # Heartbeat, reaper, scheduler background tasks
    └── handlers.py    # Business logic per job_type
```

---

## Prerequisites

| Tool | Minimum version | Notes |
|---|---|---|
| Docker | 24+ | |
| Docker Compose | v2 (plugin) | `docker compose` not `docker-compose` |
| Python | 3.11+ | Only needed to run tests outside Docker |

---

## Running the Project

### 1. Configure environment

`.env` minimum required content:

```dotenv
POSTGRES_PASSWORD=changeme
```

All other variables have defaults defined in `docker-compose.yml`.

### 2. Start all services

```bash
docker compose up --build
```

This starts four services: `postgres`, `redis`, `api`, and `worker`. The first run automatically applies `schema.sql` to a fresh database. Subsequent runs reuse the named volumes.

Wait for the API to report healthy:

```bash
docker compose ps          # check Status column
curl http://localhost:8000/api/v1/health
```

### 3. Scale workers (optional)

```bash
docker compose up --scale worker=4
```

Each worker replica derives a unique `worker_id` from its container hostname + PID, so multiple replicas share the same queue safely.

### 4. Stop

```bash
docker compose down          # keep volumes (data survives)
docker compose down -v       # destroy volumes (fresh start next time)
```

### Running without Docker (development)

```bash
# Start only the infrastructure services
docker compose up postgres redis -d

# Install dependencies
pip install -r requirements.txt -r requirements-dev.txt

# Export the DATABASE_URL pointing to the local containers
export DATABASE_URL="postgresql+asyncpg://jobqueue:dev@localhost:5432/jobqueue"
export REDIS_URL="redis://localhost:6379/0"

# Apply the schema (first time only)
psql postgresql://jobqueue:dev@localhost:5432/jobqueue -f schema.sql

# Start the API
uvicorn src.api.main:app --reload --host 0.0.0.0 --port 8000

# Start a worker (separate terminal)
python -m src.worker.main
```

---

## Running Tests

Tests run against a real PostgreSQL instance (PostgreSQL-specific types like `ENUM`, `JSONB`, and `UUID` cannot be emulated by SQLite). Redis is replaced by `fakeredis` — no real Redis required.

### 1. Start Postgres

```bash
docker compose up postgres -d
```

### 2. Create the test database

```bash
docker compose exec postgres \
  psql -U jobqueue -c "CREATE DATABASE jobqueue_test;"
```

> If you have previously run the tests and since added new columns (e.g., `job_logs.status`), drop and recreate the test database so `create_all` can apply the updated schema:
> ```bash
> docker compose exec postgres \
>   psql -U jobqueue -c "DROP DATABASE jobqueue_test; CREATE DATABASE jobqueue_test;"
> ```

### 3. Install dev dependencies

```bash
pip install -r requirements.txt -r requirements-dev.txt
```

### 4. Run the suite

```bash
pytest                          # all tests
pytest -v                       # verbose output
pytest tests/test_api.py        # API tests only
pytest tests/test_worker.py     # worker tests only
pytest --cov=src --cov-report=term-missing   # with coverage
```

`pytest.ini` sets `asyncio_mode = auto` so all async test functions run without explicit `@pytest.mark.asyncio` decorators.

---

## API Reference & Example Requests

Interactive docs (Swagger UI) are available at `http://localhost:8000/api/v1/docs` while the API is running.

### Submit a job

```bash
# Minimal — uses all defaults (priority 5, 3 retries, 300 s timeout)
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"job_type": "email", "payload": {"recipient": "user@example.com"}}' \
  | jq .
```

```bash
# High-priority webhook with custom retry settings
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "job_type":        "webhook",
    "payload":         {"url": "https://example.com/hook", "data": {"event": "signup"}},
    "priority":        9,
    "max_retries":     5,
    "timeout_seconds": 30
  }' | jq .
```

```bash
# Future-scheduled report (runs at the specified UTC time)
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "job_type":    "report",
    "scheduled_at":"2025-12-31T23:00:00Z",
    "payload":     {"format": "pdf"}
  }' | jq .
```

```bash
# Batch job with idempotency key (safe to submit multiple times)
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "job_type":        "batch",
    "payload":         {"items": [1, 2, 3, 4, 5]},
    "idempotency_key": "nightly-batch-2025-06-01"
  }' | jq .
```

Response shape (`202 Created` on first submission, `200 OK` on duplicate with same `idempotency_key`):

```json
{
  "id":           "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "job_type":     "email",
  "status":       "pending",
  "priority":     5,
  "retry_count":  0,
  "max_retries":  3,
  "progress_pct": null,
  "scheduled_at": null,
  "created_at":   "2025-06-01T12:00:00Z",
  "updated_at":   "2025-06-01T12:00:00Z"
}
```

### Poll job status

```bash
JOB_ID="3fa85f64-5717-4562-b3fc-2c963f66afa6"

curl -s http://localhost:8000/api/v1/jobs/$JOB_ID | jq .
```

The detail endpoint (`GET /jobs/{id}`) returns the full record including `payload`, `result`, `error_message`, `logs`, and all timestamps.

### List jobs with filters

```bash
# All pending jobs
curl -s "http://localhost:8000/api/v1/jobs?status=pending" | jq .

# All failed email jobs, most recent first
curl -s "http://localhost:8000/api/v1/jobs?status=failed&job_type=email&sort_by=updated_at&sort_order=desc" | jq .

# Paginate: second page of 10
curl -s "http://localhost:8000/api/v1/jobs?limit=10&offset=10" | jq .
```

### Cancel a job

```bash
curl -s -X POST http://localhost:8000/api/v1/jobs/$JOB_ID/cancel \
  -H "Content-Type: application/json" \
  -d '{"reason": "superseded by newer request"}' \
  | jq .
```

Returns `200` with the updated job. Returns `409` if the job is already in a terminal state (`completed`, `failed`, `cancelled`).

### Retry a failed job

```bash
curl -s -X POST http://localhost:8000/api/v1/jobs/$JOB_ID/retry \
  -H "Content-Type: application/json" \
  -d '{"priority_override": 8, "reset_retry_count": true}' \
  | jq .
```

Returns `202`. Only `failed` and `cancelled` jobs are eligible; all other states return `409`.

### Health check

```bash
curl -s http://localhost:8000/api/v1/health | jq .
```

```json
{
  "status": "healthy",
  "timestamp": "2025-06-01T12:00:00Z",
  "version": "1.0.0",
  "dependencies": {
    "postgres": {"status": "up", "latency_ms": 1.23},
    "redis":    {"status": "up", "latency_ms": 0.45}
  },
  "queue_stats": {
    "pending":    3,
    "processing": 1,
    "scheduled":  0,
    "failed":     0
  }
}
```

Possible `status` values: `healthy` (both dependencies up), `degraded` (Postgres up, Redis down), `unhealthy` (Postgres down).

---

## Configuration Reference

All values are read from environment variables (or a `.env` file). Defaults are suitable for local development.

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://jobqueue:dev@localhost:5432/jobqueue` | SQLAlchemy async connection string |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection string |
| `WORKER_CONCURRENCY` | `4` | Parallel poll loops per worker process |
| `HEARTBEAT_INTERVAL_SECONDS` | `15` | How often each worker writes its heartbeat |
| `HEARTBEAT_TTL_SECONDS` | `45` | Redis key TTL; must be > interval (rule: interval × 3) |
| `REAPER_INTERVAL_SECONDS` | `30` | How often the reaper scans for stale jobs |
| `SCHEDULER_INTERVAL_SECONDS` | `1` | How often scheduled jobs are promoted to the queue |
| `JOB_LOCK_TTL_MS` | `600000` | Redis lock TTL in ms (10 min); set ≥ longest job |
| `RETRY_BASE_SECONDS` | `30` | Exponential-backoff base delay |
| `RETRY_CAP_SECONDS` | `3600` | Maximum retry delay (1 hour) |
| `IDEMPOTENCY_TTL_SECONDS` | `86400` | How long idempotency keys are cached in Redis (24 h) |
| `LOG_LEVEL` | `info` | Logging level (`debug`, `info`, `warning`, `error`) |
| `DEBUG` | `false` | Enables SQLAlchemy query logging |
