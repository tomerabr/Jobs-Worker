from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.api.schemas import (
    CancelRequest,
    JobCreate,
    JobDetailResponse,
    JobListResponse,
    JobLogResponse,
    JobResponse,
    JobStatus,
    RetryRequest,
)
from src.core import redis as rdb
from src.core.config import get_settings
from src.db.database import get_db
from src.db.models import Job, JobLog

router = APIRouter(prefix="/api/v1/jobs", tags=["jobs"])
log = logging.getLogger("api.routes")

# Jobs that have reached a terminal state and cannot transition further.
TERMINAL_STATES: frozenset[str] = frozenset({"completed", "failed", "cancelled"})

# Jobs eligible for manual retry via POST /jobs/{id}/retry.
RETRYABLE_STATES: frozenset[str] = frozenset({"failed", "cancelled"})

DbSession = Annotated[AsyncSession, Depends(get_db)]

_SORT_COLUMNS = {
    "created_at": Job.created_at,
    "updated_at": Job.updated_at,
    "priority":   Job.priority,
    "status":     Job.status,
}


def _not_found(job_id: uuid.UUID) -> HTTPException:
    return HTTPException(
        status_code=404,
        detail={"error": "NOT_FOUND", "message": f"Job {job_id} not found"},
    )


# =============================================================================
# POST /api/v1/jobs  — submit a new job
# =============================================================================

@router.post("", status_code=202, response_model=JobResponse)
async def submit_job(
    body: JobCreate,
    db: DbSession,
    response: Response,
) -> JobResponse:
    settings = get_settings()
    now = datetime.now(timezone.utc)

    # Redis fast-path idempotency (sub-millisecond, before hitting Postgres).
    if body.idempotency_key:
        existing_id = await rdb.get_idempotency(body.idempotency_key)
        if existing_id:
            existing = await db.scalar(
                select(Job).where(Job.id == uuid.UUID(existing_id))
            )
            if existing:
                response.status_code = 200
                return JobResponse.model_validate(existing)

        # Postgres backstop (handles Redis TTL expiry after 24 h).
        existing = await db.scalar(
            select(Job).where(Job.idempotency_key == body.idempotency_key)
        )
        if existing:
            response.status_code = 200
            return JobResponse.model_validate(existing)

    is_scheduled = bool(body.scheduled_at and body.scheduled_at > now)

    job = Job(
        job_type=body.job_type,
        payload=body.payload,
        priority=body.priority,
        max_retries=body.max_retries,
        timeout_seconds=body.timeout_seconds,
        scheduled_at=body.scheduled_at,
        idempotency_key=body.idempotency_key,
        job_metadata=body.metadata,
        status="scheduled" if is_scheduled else "pending",
        enqueued_at=None if is_scheduled else now,
    )

    db.add(job)
    try:
        await db.commit()
    except IntegrityError:
        # Concurrent duplicate on the same idempotency_key — return the winner.
        await db.rollback()
        existing = await db.scalar(
            select(Job).where(Job.idempotency_key == body.idempotency_key)
        )
        response.status_code = 200
        return JobResponse.model_validate(existing)

    await db.refresh(job)
    job_id_str = str(job.id)

    # Append-only audit log entry for the initial status.
    db.add(JobLog(
        job_id=job.id,
        log_level="info",
        status=job.status,
        message=f"job submitted with status '{job.status}'",
    ))
    await db.commit()

    # Redis operations are best-effort: the job is durably stored in Postgres,
    # so a Redis failure must not turn a successful submission into a 500 error.
    # The Scheduler will promote scheduled jobs; a reaper handles stale ones.
    try:
        if body.idempotency_key:
            await rdb.set_idempotency(
                body.idempotency_key, job_id_str, settings.idempotency_ttl_seconds
            )

        if is_scheduled:
            await rdb.enqueue_scheduled(job_id_str, body.scheduled_at.timestamp())
        else:
            enqueue_ts_ms = int(now.timestamp() * 1000)
            await rdb.enqueue_job(job_id_str, job.priority, enqueue_ts_ms)
    except Exception:
        log.exception(
            "Redis enqueue failed for job %s — job is saved in Postgres and "
            "will be picked up by the scheduler/reaper",
            job_id_str,
        )

    return JobResponse.model_validate(job)


# =============================================================================
# GET /api/v1/jobs  — paginated list with filters
# =============================================================================

@router.get("", response_model=JobListResponse)
async def list_jobs(
    db: DbSession,
    status: JobStatus | None = Query(None),
    job_type: str | None = Query(None, max_length=100),
    priority: int | None = Query(None, ge=1, le=10),
    worker_id: str | None = Query(None),
    created_after: datetime | None = Query(None),
    created_before: datetime | None = Query(None),
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    sort_by: Literal["created_at", "updated_at", "priority", "status"] = Query("created_at"),
    sort_order: Literal["asc", "desc"] = Query("desc"),
) -> JobListResponse:
    base = select(Job)
    count_base = select(func.count(Job.id))

    if status is not None:
        base = base.where(Job.status == status.value)
        count_base = count_base.where(Job.status == status.value)
    if job_type is not None:
        base = base.where(Job.job_type == job_type)
        count_base = count_base.where(Job.job_type == job_type)
    if priority is not None:
        base = base.where(Job.priority == priority)
        count_base = count_base.where(Job.priority == priority)
    if worker_id is not None:
        base = base.where(Job.worker_id == worker_id)
        count_base = count_base.where(Job.worker_id == worker_id)
    if created_after is not None:
        base = base.where(Job.created_at >= created_after)
        count_base = count_base.where(Job.created_at >= created_after)
    if created_before is not None:
        base = base.where(Job.created_at < created_before)
        count_base = count_base.where(Job.created_at < created_before)

    total: int = (await db.scalar(count_base)) or 0

    sort_col = _SORT_COLUMNS[sort_by]
    order = sort_col.asc() if sort_order == "asc" else sort_col.desc()
    rows = (await db.scalars(base.order_by(order).offset(offset).limit(limit))).all()

    return JobListResponse(
        items=[JobResponse.model_validate(r) for r in rows],
        total=total,
        limit=limit,
        offset=offset,
    )


# =============================================================================
# GET /api/v1/jobs/{job_id}  — full detail including logs
# =============================================================================

@router.get("/{job_id}", response_model=JobDetailResponse)
async def get_job(job_id: uuid.UUID, db: DbSession) -> JobDetailResponse:
    job = await db.scalar(select(Job).where(Job.id == job_id))
    if job is None:
        raise _not_found(job_id)

    # Load logs separately so we can apply ORDER BY and LIMIT at the query level
    # rather than loading the entire relationship and slicing in Python.
    # This also avoids touching the lazy-loaded relationship in async context.
    logs = (await db.scalars(
        select(JobLog)
        .where(JobLog.job_id == job_id)
        .order_by(JobLog.created_at.desc())
        .limit(100)
    )).all()

    # Explicit construction maps ORM column names to API field names:
    #   job.last_error   → error_message
    #   job.job_metadata → metadata
    return JobDetailResponse(
        id=job.id,
        job_type=job.job_type,
        status=job.status,
        priority=job.priority,
        retry_count=job.retry_count,
        max_retries=job.max_retries,
        progress_pct=job.progress_pct,
        scheduled_at=job.scheduled_at,
        created_at=job.created_at,
        updated_at=job.updated_at,
        payload=job.payload or {},
        result=job.result,
        error_message=job.last_error,
        worker_id=job.worker_id,
        timeout_seconds=job.timeout_seconds,
        started_at=job.started_at,
        completed_at=job.completed_at,
        metadata=job.job_metadata or {},
        logs=[JobLogResponse.model_validate(lg) for lg in logs],
    )


# =============================================================================
# POST /api/v1/jobs/{job_id}/cancel
# =============================================================================

@router.post("/{job_id}/cancel", response_model=JobResponse)
async def cancel_job(
    job_id: uuid.UUID,
    db: DbSession,
    body: CancelRequest | None = None,
) -> JobResponse:
    job = await db.scalar(select(Job).where(Job.id == job_id))
    if job is None:
        raise _not_found(job_id)

    if job.status in TERMINAL_STATES:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "INVALID_TRANSITION",
                "message": f"Job is already {job.status} and cannot be cancelled",
            },
        )

    # Remove the job from Redis before updating Postgres, so the worker can't
    # race to claim it between the two writes.
    job_id_str = str(job.id)
    if job.status == "pending":
        await rdb.get_redis().zrem("jobs:queue", job_id_str)
    elif job.status == "scheduled":
        await rdb.get_redis().zrem("jobs:scheduled", job_id_str)
    elif job.status == "processing":
        # Signal the worker; it checks this key at every safe yield point.
        await rdb.set_cancel_signal(job_id_str, job.timeout_seconds)

    job.status = "cancelled"
    job.completed_at = datetime.now(timezone.utc)

    db.add(JobLog(
        job_id=job.id,
        log_level="info",
        status="cancelled",
        message="job cancelled via API request",
        log_metadata={"reason": body.reason if body else None},
    ))

    await db.commit()
    await db.refresh(job)
    return JobResponse.model_validate(job)


# =============================================================================
# POST /api/v1/jobs/{job_id}/retry
# =============================================================================

@router.post("/{job_id}/retry", status_code=202, response_model=JobResponse)
async def retry_job(
    job_id: uuid.UUID,
    db: DbSession,
    body: RetryRequest | None = None,
) -> JobResponse:
    job = await db.scalar(select(Job).where(Job.id == job_id))
    if job is None:
        raise _not_found(job_id)

    if job.status not in RETRYABLE_STATES:
        raise HTTPException(
            status_code=409,
            detail={
                "error": "INVALID_TRANSITION",
                "message": (
                    f"Job in '{job.status}' state cannot be retried. "
                    "Only 'failed' or 'cancelled' jobs are eligible."
                ),
            },
        )

    req = body or RetryRequest()

    if req.reset_retry_count:
        job.retry_count = 0
    else:
        job.retry_count += 1

    if req.priority_override is not None:
        job.priority = req.priority_override

    now = datetime.now(timezone.utc)
    job.status = "pending"
    job.enqueued_at = now
    job.started_at = None
    job.completed_at = None
    job.last_error = None
    job.worker_id = None
    job.worker_heartbeat_at = None

    db.add(JobLog(
        job_id=job.id,
        log_level="info",
        status="pending",
        message="job re-queued for retry via API request",
        log_metadata={
            "retry_count":      job.retry_count,
            "priority":         job.priority,
            "reset_retry_count": req.reset_retry_count,
        },
    ))

    await db.commit()
    await db.refresh(job)

    # Re-enqueue in Redis so the worker can pick it up immediately.
    enqueue_ts_ms = int(now.timestamp() * 1000)
    await rdb.enqueue_job(str(job.id), job.priority, enqueue_ts_ms)

    return JobResponse.model_validate(job)
