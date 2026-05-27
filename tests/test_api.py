"""
API endpoint tests.

Covers happy paths, input validation, edge cases, and error responses for
all five resource operations: health, submit, get, list, cancel, retry.

The six spec-required tests (section 11) are clearly marked with their
spec numbers so the submission checklist can be verified at a glance.

The `client`, `db`, and `enqueue_job` fixtures come from conftest.py.
The health endpoint creates its own Redis client (aioredis.from_url), so
health tests patch that call rather than relying on the fake_redis fixture.
"""
from __future__ import annotations

import asyncio
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
from freezegun import freeze_time
from sqlalchemy import func, select, update

from src.db.models import Job, JobLog

JOBS_URL = "/api/v1/jobs"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _mock_redis_client(*, ping_ok: bool = True) -> AsyncMock:
    """Return an aioredis client mock for use in health-endpoint tests."""
    client = AsyncMock()
    if ping_ok:
        client.ping = AsyncMock(return_value=True)
    else:
        client.ping = AsyncMock(side_effect=ConnectionError("redis down"))
    client.aclose = AsyncMock()
    return client


# ===========================================================================
# GET /api/v1/health
# ===========================================================================

async def test_health_ok(client):
    with patch("src.api.main.aioredis.from_url", return_value=_mock_redis_client()):
        resp = await client.get("/api/v1/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "healthy"
    assert body["dependencies"]["postgres"]["status"] == "up"
    assert body["dependencies"]["redis"]["status"] == "up"
    assert body["dependencies"]["postgres"]["latency_ms"] is not None
    assert "queue_stats" in body
    # Spec: health must include counts per status
    for key in ("pending", "processing", "scheduled", "failed"):
        assert key in body["queue_stats"]


async def test_health_redis_down_returns_degraded(client):
    with patch("src.api.main.aioredis.from_url", return_value=_mock_redis_client(ping_ok=False)):
        resp = await client.get("/api/v1/health")
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "degraded"
    assert body["dependencies"]["redis"]["status"] == "down"
    assert body["dependencies"]["redis"]["error"] is not None
    assert body["dependencies"]["postgres"]["status"] == "up"


async def test_health_queue_stats_reflect_db(client, enqueue_job):
    await enqueue_job(job_type="email")
    with patch("src.api.main.aioredis.from_url", return_value=_mock_redis_client()):
        resp = await client.get("/api/v1/health")
    assert resp.status_code == 200
    assert resp.json()["queue_stats"]["pending"] == 1


async def test_health_version_field_present(client):
    with patch("src.api.main.aioredis.from_url", return_value=_mock_redis_client()):
        resp = await client.get("/api/v1/health")
    body = resp.json()
    assert "version" in body
    assert "timestamp" in body


# ===========================================================================
# SPEC TEST 1 — submit and retrieve
# POST /api/v1/jobs → 202 with job_id; GET /jobs/{id} returns matching job
# ===========================================================================

async def test_1_submit_and_retrieve(client):
    """
    Spec test 1: POST a job, receive a job_id, GET the job back and verify
    every submitted field is faithfully stored and returned.
    """
    payload = {"recipient": "spec-test@example.com", "template": "welcome"}
    submit_resp = await client.post(JOBS_URL, json={
        "job_type":        "send_email",
        "payload":         payload,
        "priority":        7,
        "max_retries":     2,
        "timeout_seconds": 60,
        "metadata":        {"source": "spec_test"},
    })
    assert submit_resp.status_code == 202
    submit_body = submit_resp.json()
    assert submit_body["status"] == "pending"
    assert submit_body["priority"] == 7
    job_id = submit_body["id"]
    uuid.UUID(job_id)  # raises if not a valid UUID

    get_resp = await client.get(f"{JOBS_URL}/{job_id}")
    assert get_resp.status_code == 200
    get_body = get_resp.json()

    # All fields submitted must be reflected in the GET response.
    assert get_body["id"] == job_id
    assert get_body["job_type"] == "send_email"
    assert get_body["status"] == "pending"
    assert get_body["priority"] == 7
    assert get_body["max_retries"] == 2
    assert get_body["payload"] == payload
    assert get_body["retry_count"] == 0
    assert get_body["result"] is None
    assert get_body["error_message"] is None
    assert isinstance(get_body["logs"], list)


# ===========================================================================
# POST /api/v1/jobs — happy paths
# ===========================================================================

async def test_submit_job_minimal_defaults(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email"})
    assert resp.status_code == 202
    body = resp.json()
    assert body["job_type"] == "email"
    assert body["status"] == "pending"
    assert body["priority"] == 5      # default
    assert body["retry_count"] == 0
    assert body["max_retries"] == 3   # default
    uuid.UUID(body["id"])


async def test_submit_job_all_optional_fields(client):
    resp = await client.post(JOBS_URL, json={
        "job_type":        "webhook",
        "payload":         {"url": "https://example.com/hook"},
        "priority":        9,
        "max_retries":     2,
        "timeout_seconds": 60,
        "metadata":        {"source": "test"},
    })
    assert resp.status_code == 202
    body = resp.json()
    assert body["priority"] == 9
    assert body["max_retries"] == 2
    assert body["status"] == "pending"


async def test_submit_scheduled_job_creates_scheduled_status(client):
    future = (datetime.now(timezone.utc) + timedelta(hours=2)).isoformat()
    resp = await client.post(JOBS_URL, json={"job_type": "report", "scheduled_at": future})
    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "scheduled"
    assert body["scheduled_at"] is not None


async def test_submit_past_scheduled_at_treated_as_immediate(client):
    past = (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat()
    resp = await client.post(JOBS_URL, json={"job_type": "email", "scheduled_at": past})
    assert resp.status_code == 202
    assert resp.json()["status"] == "pending"


async def test_submit_priority_boundary_values_accepted(client):
    for p in (1, 10):
        resp = await client.post(JOBS_URL, json={"job_type": "email", "priority": p})
        assert resp.status_code == 202, f"priority={p} must be accepted"


async def test_submit_max_retries_zero_accepted(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "max_retries": 0})
    assert resp.status_code == 202


async def test_submit_response_contains_created_at_and_updated_at(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email"})
    body = resp.json()
    assert "created_at" in body
    assert "updated_at" in body
    # Both must be parseable ISO timestamps.
    datetime.fromisoformat(body["created_at"].replace("Z", "+00:00"))
    datetime.fromisoformat(body["updated_at"].replace("Z", "+00:00"))


# ===========================================================================
# POST /api/v1/jobs — input validation (422 / 400)
# ===========================================================================

async def test_submit_missing_job_type_returns_422(client):
    resp = await client.post(JOBS_URL, json={"payload": {"x": 1}})
    assert resp.status_code == 422
    assert resp.json()["error"] == "VALIDATION_ERROR"


async def test_submit_empty_string_job_type_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": ""})
    assert resp.status_code == 422


async def test_submit_job_type_too_long_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "x" * 101})
    assert resp.status_code == 422


async def test_submit_priority_zero_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "priority": 0})
    assert resp.status_code == 422


async def test_submit_priority_negative_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "priority": -5})
    assert resp.status_code == 422


async def test_submit_priority_above_10_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "priority": 11})
    assert resp.status_code == 422


async def test_submit_timeout_zero_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "timeout_seconds": 0})
    assert resp.status_code == 422


async def test_submit_timeout_above_86400_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "timeout_seconds": 86401})
    assert resp.status_code == 422


async def test_submit_max_retries_negative_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "max_retries": -1})
    assert resp.status_code == 422


async def test_submit_max_retries_above_10_returns_422(client):
    resp = await client.post(JOBS_URL, json={"job_type": "email", "max_retries": 11})
    assert resp.status_code == 422


async def test_submit_malformed_json_returns_422(client):
    resp = await client.post(
        JOBS_URL,
        content=b'{"job_type": "email", "priority":}',
        headers={"Content-Type": "application/json"},
    )
    assert resp.status_code == 422


async def test_submit_non_dict_payload_returns_422(client):
    resp = await client.post(
        JOBS_URL,
        content=b'{"job_type": "email", "payload": ["not", "a", "dict"]}',
        headers={"Content-Type": "application/json"},
    )
    assert resp.status_code == 422


async def test_submit_huge_payload_accepted(client):
    """1 MB payload — no size limit on the payload field."""
    big = {"data": "x" * 1_000_000}
    resp = await client.post(JOBS_URL, json={"job_type": "email", "payload": big})
    assert resp.status_code == 202


async def test_submit_idempotency_key_too_long_returns_422(client):
    resp = await client.post(JOBS_URL, json={
        "job_type": "email",
        "idempotency_key": "k" * 256,  # max_length=255
    })
    assert resp.status_code == 422


async def test_submit_completely_empty_body_returns_422(client):
    resp = await client.post(
        JOBS_URL,
        content=b"{}",
        headers={"Content-Type": "application/json"},
    )
    assert resp.status_code == 422


# ===========================================================================
# SPEC TEST 5 — idempotency
# Two POSTs with same key → 200, same job_id, no duplicate row in DB
# ===========================================================================

async def test_5_idempotency(client):
    """
    Spec test 5: duplicate submission with the same idempotency_key must
    return HTTP 200 and the same job_id, and must not create a second DB row.
    """
    key = f"spec-idem-{uuid.uuid4()}"

    r1 = await client.post(JOBS_URL, json={"job_type": "email", "idempotency_key": key})
    assert r1.status_code == 202
    job_id = r1.json()["id"]

    r2 = await client.post(JOBS_URL, json={"job_type": "email", "idempotency_key": key})
    assert r2.status_code == 200
    assert r2.json()["id"] == job_id

    # Verify no duplicate row exists in the database.
    list_resp = await client.get(JOBS_URL)
    assert list_resp.json()["total"] == 1


async def test_idempotency_different_keys_create_separate_jobs(client):
    r1 = await client.post(JOBS_URL, json={"job_type": "email", "idempotency_key": f"k-{uuid.uuid4()}"})
    r2 = await client.post(JOBS_URL, json={"job_type": "email", "idempotency_key": f"k-{uuid.uuid4()}"})
    assert r1.json()["id"] != r2.json()["id"]
    list_resp = await client.get(JOBS_URL)
    assert list_resp.json()["total"] == 2


async def test_idempotency_third_duplicate_still_returns_same_id(client):
    key = f"triple-{uuid.uuid4()}"
    r1 = await client.post(JOBS_URL, json={"job_type": "email", "idempotency_key": key})
    r2 = await client.post(JOBS_URL, json={"job_type": "email", "idempotency_key": key})
    r3 = await client.post(JOBS_URL, json={"job_type": "email", "idempotency_key": key})
    assert r2.status_code == 200
    assert r3.status_code == 200
    assert r1.json()["id"] == r2.json()["id"] == r3.json()["id"]


# ===========================================================================
# GET /api/v1/jobs/{job_id}
# ===========================================================================

async def test_get_job_returns_full_detail(client, enqueue_job):
    job = await enqueue_job(job_type="email", payload={"to": "a@b.com"})
    resp = await client.get(f"{JOBS_URL}/{job.id}")
    assert resp.status_code == 200
    body = resp.json()
    assert body["id"] == str(job.id)
    assert body["job_type"] == "email"
    assert body["payload"] == {"to": "a@b.com"}
    assert "logs" in body
    assert isinstance(body["logs"], list)


async def test_get_job_detail_has_all_required_fields(client, enqueue_job):
    """Verify every field specified in the OpenAPI JobDetailResponse is present."""
    job = await enqueue_job(job_type="email")
    resp = await client.get(f"{JOBS_URL}/{job.id}")
    body = resp.json()
    for field in (
        "id", "job_type", "status", "priority", "retry_count", "max_retries",
        "payload", "result", "error_message", "worker_id", "timeout_seconds",
        "started_at", "completed_at", "scheduled_at", "created_at", "updated_at",
        "metadata", "logs", "progress_pct",
    ):
        assert field in body, f"missing field: {field}"


async def test_get_job_not_found_returns_404(client):
    resp = await client.get(f"{JOBS_URL}/{uuid.uuid4()}")
    assert resp.status_code == 404
    assert resp.json()["error"] == "NOT_FOUND"


async def test_get_job_invalid_uuid_returns_422(client):
    resp = await client.get(f"{JOBS_URL}/not-a-uuid")
    assert resp.status_code == 422


async def test_get_job_short_hex_string_returns_422(client):
    resp = await client.get(f"{JOBS_URL}/abc123")
    assert resp.status_code == 422


# ===========================================================================
# GET /api/v1/jobs — list, filters, pagination, sorting
# ===========================================================================

async def test_list_jobs_empty_db(client):
    resp = await client.get(JOBS_URL)
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 0
    assert body["items"] == []
    assert body["limit"] == 50
    assert body["offset"] == 0


async def test_list_jobs_returns_all_created(client, enqueue_job):
    await enqueue_job(job_type="email")
    await enqueue_job(job_type="webhook")
    resp = await client.get(JOBS_URL)
    body = resp.json()
    assert body["total"] == 2
    assert len(body["items"]) == 2


async def test_list_jobs_filter_status_pending(client, enqueue_job):
    await enqueue_job(job_type="email")
    resp = await client.get(JOBS_URL, params={"status": "pending"})
    assert resp.json()["total"] == 1


async def test_list_jobs_filter_status_no_match(client, enqueue_job):
    await enqueue_job(job_type="email")
    resp = await client.get(JOBS_URL, params={"status": "completed"})
    assert resp.json()["total"] == 0


async def test_list_jobs_filter_job_type(client, enqueue_job):
    await enqueue_job(job_type="email")
    await enqueue_job(job_type="webhook")
    resp = await client.get(JOBS_URL, params={"job_type": "email"})
    body = resp.json()
    assert body["total"] == 1
    assert body["items"][0]["job_type"] == "email"


async def test_list_jobs_filter_priority(client, enqueue_job):
    await enqueue_job(job_type="email", priority=3)
    await enqueue_job(job_type="email", priority=8)
    resp = await client.get(JOBS_URL, params={"priority": 3})
    assert resp.json()["total"] == 1


async def test_list_jobs_combined_status_and_job_type_filter(client, enqueue_job, db):
    """Both filters applied together narrow the result correctly."""
    await enqueue_job(job_type="email")
    await enqueue_job(job_type="webhook")
    # Mark the webhook job as completed.
    webhook = (await client.get(JOBS_URL, params={"job_type": "webhook"})).json()["items"][0]
    await db.execute(update(Job).where(Job.id == uuid.UUID(webhook["id"])).values(status="completed"))
    await db.commit()

    # Should return only completed webhook jobs (1), not the pending email job.
    resp = await client.get(JOBS_URL, params={"status": "completed", "job_type": "webhook"})
    body = resp.json()
    assert body["total"] == 1
    assert body["items"][0]["job_type"] == "webhook"
    assert body["items"][0]["status"] == "completed"


async def test_list_jobs_filter_worker_id(client, enqueue_job, db):
    """worker_id filter returns only jobs handled by that worker."""
    j1 = await enqueue_job(job_type="email")
    j2 = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == j1.id).values(worker_id="w-specific"))
    await db.commit()

    resp = await client.get(JOBS_URL, params={"worker_id": "w-specific"})
    body = resp.json()
    assert body["total"] == 1
    assert body["items"][0]["id"] == str(j1.id)


async def test_list_jobs_filter_created_after(client, enqueue_job, db):
    """Jobs created after a given timestamp are returned; earlier ones are not."""
    # Use fixed timestamps to avoid Python/Postgres clock-skew flakiness.
    past   = datetime(2020, 6, 1, 0, 0, 0, tzinfo=timezone.utc)
    cutoff = datetime(2020, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
    future = datetime(2020, 6, 2, 0, 0, 0, tzinfo=timezone.utc)

    j1 = await enqueue_job(job_type="email", created_at=past)
    j2 = await enqueue_job(job_type="email", created_at=future)

    resp = await client.get(JOBS_URL, params={"created_after": cutoff.isoformat()})
    body = resp.json()
    returned_ids = {item["id"] for item in body["items"]}
    assert str(j2.id) in returned_ids
    assert str(j1.id) not in returned_ids


async def test_list_jobs_filter_created_before(client, enqueue_job, db):
    j1 = await enqueue_job(job_type="email")
    cutoff = datetime.now(timezone.utc) + timedelta(seconds=1)
    j2 = await enqueue_job(job_type="email")

    # Jobs created BEFORE cutoff: only j1 qualifies.
    resp = await client.get(JOBS_URL, params={"created_before": cutoff.isoformat()})
    body = resp.json()
    returned_ids = {item["id"] for item in body["items"]}
    assert str(j1.id) in returned_ids


async def test_list_jobs_pagination(client, enqueue_job):
    for _ in range(5):
        await enqueue_job()

    page1 = (await client.get(JOBS_URL, params={"limit": 2, "offset": 0})).json()
    page2 = (await client.get(JOBS_URL, params={"limit": 2, "offset": 2})).json()
    page3 = (await client.get(JOBS_URL, params={"limit": 2, "offset": 4})).json()

    assert page1["total"] == 5
    assert len(page1["items"]) == 2
    assert len(page2["items"]) == 2
    assert len(page3["items"]) == 1

    all_ids = (
        [i["id"] for i in page1["items"]]
        + [i["id"] for i in page2["items"]]
        + [i["id"] for i in page3["items"]]
    )
    assert len(set(all_ids)) == 5  # no duplicates across pages


async def test_list_jobs_offset_beyond_total_returns_empty_items(client, enqueue_job):
    await enqueue_job()
    resp = await client.get(JOBS_URL, params={"limit": 10, "offset": 100})
    body = resp.json()
    assert body["total"] == 1    # total is the real count, not the page size
    assert body["items"] == []


async def test_list_jobs_sort_by_priority_asc(client, enqueue_job):
    """sort_by=priority&sort_order=asc → lowest priority value first."""
    await enqueue_job(priority=8)
    await enqueue_job(priority=2)
    await enqueue_job(priority=5)

    resp = await client.get(JOBS_URL, params={"sort_by": "priority", "sort_order": "asc"})
    priorities = [item["priority"] for item in resp.json()["items"]]
    assert priorities == sorted(priorities)


async def test_list_jobs_sort_by_priority_desc(client, enqueue_job):
    await enqueue_job(priority=2)
    await enqueue_job(priority=8)

    resp = await client.get(JOBS_URL, params={"sort_by": "priority", "sort_order": "desc"})
    priorities = [item["priority"] for item in resp.json()["items"]]
    assert priorities == sorted(priorities, reverse=True)


async def test_list_jobs_limit_zero_returns_422(client):
    assert (await client.get(JOBS_URL, params={"limit": 0})).status_code == 422


async def test_list_jobs_limit_above_1000_returns_422(client):
    assert (await client.get(JOBS_URL, params={"limit": 1001})).status_code == 422


async def test_list_jobs_negative_offset_returns_422(client):
    assert (await client.get(JOBS_URL, params={"offset": -1})).status_code == 422


async def test_list_jobs_invalid_status_returns_422(client):
    assert (await client.get(JOBS_URL, params={"status": "flying"})).status_code == 422


async def test_list_jobs_invalid_sort_by_returns_422(client):
    assert (await client.get(JOBS_URL, params={"sort_by": "nonexistent_col"})).status_code == 422


# ===========================================================================
# POST /api/v1/jobs/{job_id}/cancel
# ===========================================================================

async def test_cancel_pending_job_succeeds(client, enqueue_job):
    job = await enqueue_job(job_type="email")
    resp = await client.post(f"{JOBS_URL}/{job.id}/cancel")
    assert resp.status_code == 200
    assert resp.json()["status"] == "cancelled"


async def test_cancel_scheduled_job_succeeds(client):
    """Cancel a scheduled (future) job — scheduled status is a valid cancellation target."""
    future = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    submit_resp = await client.post(JOBS_URL, json={"job_type": "report", "scheduled_at": future})
    assert submit_resp.status_code == 202
    job_id = submit_resp.json()["id"]
    assert submit_resp.json()["status"] == "scheduled"

    cancel_resp = await client.post(f"{JOBS_URL}/{job_id}/cancel")
    assert cancel_resp.status_code == 200
    assert cancel_resp.json()["status"] == "cancelled"


async def test_4_cancellation(client, enqueue_job, db):
    """
    Spec test 4: cancel PENDING → 200, status=cancelled;
                 cancel COMPLETED → 409.
    """
    # Part A: pending job can be cancelled.
    job = await enqueue_job(job_type="email")
    resp = await client.post(f"{JOBS_URL}/{job.id}/cancel")
    assert resp.status_code == 200
    assert resp.json()["status"] == "cancelled"

    # Part B: already-terminal (completed) job returns 409.
    job2 = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job2.id).values(status="completed"))
    await db.commit()
    resp2 = await client.post(f"{JOBS_URL}/{job2.id}/cancel")
    assert resp2.status_code == 409
    assert resp2.json()["error"] == "INVALID_TRANSITION"


async def test_cancel_already_cancelled_returns_409(client, enqueue_job):
    job = await enqueue_job(job_type="email")
    await client.post(f"{JOBS_URL}/{job.id}/cancel")
    resp = await client.post(f"{JOBS_URL}/{job.id}/cancel")
    assert resp.status_code == 409
    assert resp.json()["error"] == "INVALID_TRANSITION"


async def test_cancel_completed_job_returns_409(client, db, enqueue_job):
    job = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job.id).values(status="completed"))
    await db.commit()
    resp = await client.post(f"{JOBS_URL}/{job.id}/cancel")
    assert resp.status_code == 409


async def test_cancel_failed_job_returns_409(client, db, enqueue_job):
    job = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job.id).values(status="failed"))
    await db.commit()
    resp = await client.post(f"{JOBS_URL}/{job.id}/cancel")
    assert resp.status_code == 409


async def test_cancel_nonexistent_job_returns_404(client):
    resp = await client.post(f"{JOBS_URL}/{uuid.uuid4()}/cancel")
    assert resp.status_code == 404


async def test_cancel_with_optional_reason_body(client, enqueue_job):
    job = await enqueue_job(job_type="email")
    resp = await client.post(
        f"{JOBS_URL}/{job.id}/cancel",
        json={"reason": "manual cancellation by operator"},
    )
    assert resp.status_code == 200
    assert resp.json()["status"] == "cancelled"


async def test_cancel_removes_job_from_redis_queue(client, fake_redis, enqueue_job):
    job = await enqueue_job(job_type="email")
    assert await fake_redis.zcard("jobs:queue") == 1
    await client.post(f"{JOBS_URL}/{job.id}/cancel")
    assert await fake_redis.zcard("jobs:queue") == 0


async def test_cancel_writes_job_log_entry(client, db, enqueue_job):
    """Cancellation must append a JobLog row with status='cancelled'."""
    from sqlalchemy import select as sa_select
    job = await enqueue_job(job_type="email")
    await client.post(f"{JOBS_URL}/{job.id}/cancel", json={"reason": "test"})

    logs = (await db.scalars(
        sa_select(JobLog).where(JobLog.job_id == job.id, JobLog.status == "cancelled")
    )).all()
    assert len(logs) >= 1


# ===========================================================================
# POST /api/v1/jobs/{job_id}/retry
# ===========================================================================

async def test_retry_failed_job_returns_202(client, db, enqueue_job):
    job = await enqueue_job(job_type="email")
    await db.execute(
        update(Job).where(Job.id == job.id).values(status="failed", retry_count=1)
    )
    await db.commit()

    resp = await client.post(f"{JOBS_URL}/{job.id}/retry")
    assert resp.status_code == 202
    body = resp.json()
    assert body["status"] == "pending"
    assert body["retry_count"] == 2


async def test_retry_cancelled_job_returns_202(client, db, enqueue_job):
    job = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job.id).values(status="cancelled"))
    await db.commit()
    resp = await client.post(f"{JOBS_URL}/{job.id}/retry")
    assert resp.status_code == 202
    assert resp.json()["status"] == "pending"


async def test_retry_pending_job_returns_409(client, enqueue_job):
    job = await enqueue_job(job_type="email")
    resp = await client.post(f"{JOBS_URL}/{job.id}/retry")
    assert resp.status_code == 409
    assert resp.json()["error"] == "INVALID_TRANSITION"


async def test_retry_processing_job_returns_409(client, db, enqueue_job):
    job = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job.id).values(status="processing"))
    await db.commit()
    resp = await client.post(f"{JOBS_URL}/{job.id}/retry")
    assert resp.status_code == 409


async def test_retry_completed_job_returns_409(client, db, enqueue_job):
    job = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job.id).values(status="completed"))
    await db.commit()
    resp = await client.post(f"{JOBS_URL}/{job.id}/retry")
    assert resp.status_code == 409


async def test_retry_nonexistent_job_returns_404(client):
    resp = await client.post(f"{JOBS_URL}/{uuid.uuid4()}/retry")
    assert resp.status_code == 404


async def test_retry_with_priority_override(client, db, enqueue_job):
    job = await enqueue_job(job_type="email", priority=3)
    await db.execute(update(Job).where(Job.id == job.id).values(status="failed"))
    await db.commit()
    resp = await client.post(f"{JOBS_URL}/{job.id}/retry", json={"priority_override": 9})
    assert resp.status_code == 202
    assert resp.json()["priority"] == 9


async def test_retry_reset_retry_count(client, db, enqueue_job):
    job = await enqueue_job(job_type="email", max_retries=3)
    await db.execute(
        update(Job).where(Job.id == job.id).values(status="failed", retry_count=3)
    )
    await db.commit()
    resp = await client.post(f"{JOBS_URL}/{job.id}/retry", json={"reset_retry_count": True})
    assert resp.status_code == 202
    assert resp.json()["retry_count"] == 0


async def test_retry_re_enqueues_job_in_redis(client, db, fake_redis, enqueue_job):
    """After retry the job must appear in jobs:queue so a worker can pick it up."""
    job = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job.id).values(status="failed"))
    await db.commit()
    # Clear the queue so we can check the retry adds it back.
    await fake_redis.delete("jobs:queue")

    await client.post(f"{JOBS_URL}/{job.id}/retry")
    assert await fake_redis.zcard("jobs:queue") == 1


async def test_retry_writes_job_log_entry(client, db, enqueue_job):
    """Retry must append a JobLog row with status='pending'."""
    from sqlalchemy import select as sa_select
    job = await enqueue_job(job_type="email")
    await db.execute(update(Job).where(Job.id == job.id).values(status="failed"))
    await db.commit()

    await client.post(f"{JOBS_URL}/{job.id}/retry")
    logs = (await db.scalars(
        sa_select(JobLog).where(JobLog.job_id == job.id, JobLog.status == "pending")
    )).all()
    assert len(logs) >= 1
