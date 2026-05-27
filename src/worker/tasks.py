from __future__ import annotations

import asyncio
import logging
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from sqlalchemy import func, select, update

from src.core import redis as rdb
from src.core.config import get_settings
from src.db.database import AsyncSessionLocal
from src.db.models import Job, JobLog

log = logging.getLogger("worker.tasks")


# ---------------------------------------------------------------------------
# Shared sleep helper
# ---------------------------------------------------------------------------

async def _interruptible_sleep(seconds: float, shutdown: asyncio.Event) -> None:
    """Sleep for up to `seconds`, returning early if `shutdown` fires."""
    try:
        await asyncio.wait_for(shutdown.wait(), timeout=seconds)
    except (asyncio.TimeoutError, TimeoutError):
        pass  # normal expiry — not an error


# =============================================================================
# Heartbeat task
# =============================================================================

async def run_heartbeat(worker_id: str, shutdown: asyncio.Event) -> None:
    """
    Refreshes worker:{worker_id}:heartbeat in Redis every heartbeat_interval_seconds.
    Pure Redis — never touches Postgres, so it can never be delayed by DB load.
    """
    settings = get_settings()
    log.info(
        "heartbeat task started (interval=%ds ttl=%ds)",
        settings.heartbeat_interval_seconds,
        settings.heartbeat_ttl_seconds,
        extra={"worker_id": worker_id},
    )

    while not shutdown.is_set():
        try:
            await rdb.get_redis().set(
                f"worker:{worker_id}:heartbeat",
                datetime.now(timezone.utc).isoformat(),
                ex=settings.heartbeat_ttl_seconds,
            )
            log.info(
                "worker heartbeat ok (ttl=%ds)",
                settings.heartbeat_ttl_seconds,
                extra={"worker_id": worker_id},
            )
        except Exception as e:
            log.error(
                "worker heartbeat Redis SET failed: %s",
                e,
                extra={"worker_id": worker_id},
            )

        await _interruptible_sleep(settings.heartbeat_interval_seconds, shutdown)

    log.info("heartbeat task stopped", extra={"worker_id": worker_id})


# =============================================================================
# Reaper task
# =============================================================================

async def run_reaper(worker_id: str, shutdown: asyncio.Event) -> None:
    """
    Scans Postgres every reaper_interval_seconds for jobs stuck in 'processing'
    whose worker_heartbeat_at has expired. Retries or permanently fails each.
    """
    settings = get_settings()
    log.info(
        "reaper task started (interval=%ds stale_after=%ds)",
        settings.reaper_interval_seconds,
        settings.heartbeat_ttl_seconds,
        extra={"worker_id": worker_id},
    )

    while not shutdown.is_set():
        # Sleep FIRST — on a fresh start no jobs can be stale yet.
        await _interruptible_sleep(settings.reaper_interval_seconds, shutdown)
        if shutdown.is_set():
            break

        try:
            await _reap_once(worker_id, settings)
        except Exception as e:
            log.error(
                "reaper cycle failed: %s",
                e,
                extra={"worker_id": worker_id},
                exc_info=True,
            )

    log.info("reaper task stopped", extra={"worker_id": worker_id})


async def _reap_once(worker_id: str, settings) -> None:
    staleness = timedelta(seconds=settings.heartbeat_ttl_seconds)

    # ----------------------------------------------------------------
    # Phase 1 — identify stale jobs.
    # Extract all attributes to plain Python types within this session
    # so we never touch a detached ORM object later.
    # ----------------------------------------------------------------
    stale: list[dict] = []
    async with AsyncSessionLocal() as session:
        try:
            rows = (await session.scalars(
                select(Job)
                .where(Job.status == "processing")
                .where(Job.worker_heartbeat_at < func.now() - staleness)
            )).all()
            stale = [
                {
                    "id":          row.id,
                    "job_type":    row.job_type,
                    "retry_count": row.retry_count,
                    "max_retries": row.max_retries,
                    "worker_id":   row.worker_id,
                }
                for row in rows
            ]
            await session.commit()
        except Exception as e:
            await session.rollback()
            log.error("reaper: failed to query stale jobs: %s", e, extra={"worker_id": worker_id})
            return

    if not stale:
        log.debug("reaper: no stale jobs", extra={"worker_id": worker_id})
        return

    log.warning(
        "reaper: %d stale job(s) found — recovering",
        len(stale),
        extra={"worker_id": worker_id},
    )

    # ----------------------------------------------------------------
    # Phase 2 — reclaim each stale job individually.
    # ----------------------------------------------------------------
    for data in stale:
        try:
            await _reclaim_job(data, worker_id, settings)
        except Exception as e:
            log.error(
                "reaper: failed to reclaim job %s: %s",
                data["id"],
                e,
                extra={"worker_id": worker_id, "job_id": str(data["id"])},
                exc_info=True,
            )


async def _reclaim_job(data: dict, worker_id: str, settings) -> None:
    """Requeue a single stale job for retry, or mark it permanently failed."""
    job_id: uuid.UUID = data["id"]
    job_id_str = str(job_id)
    dead_worker = data["worker_id"] or "unknown"
    retry_count = data["retry_count"]
    max_retries = data["max_retries"]

    if retry_count < max_retries:
        next_attempt = retry_count + 1
        delay = random.uniform(
            0.0,
            min(
                settings.retry_base_seconds * (2 ** retry_count),
                float(settings.retry_cap_seconds),
            ),
        )
        retry_at = time.time() + delay

        # ----------------------------------------------------------------
        # Write: claim the row (optimistic guard on status='processing').
        # ALWAYS commit — even 0-row updates start a transaction, and
        # exiting async with without commit causes a ROLLBACK in PG logs.
        # ----------------------------------------------------------------
        claimed = False
        async with AsyncSessionLocal() as session:
            try:
                result = await session.execute(
                    update(Job)
                    .where(Job.id == job_id, Job.status == "processing")
                    .values(
                        status="pending",
                        retry_count=next_attempt,
                        last_error=f"reaped: worker '{dead_worker}' stopped heartbeating",
                        started_at=None,
                        worker_id=None,
                        worker_heartbeat_at=None,
                    )
                )
                if result.rowcount > 0:
                    claimed = True
                    session.add(JobLog(
                        job_id=job_id,
                        log_level="warning",
                        status="pending",
                        message=(
                            f"reaped: worker '{dead_worker}' missed heartbeat — "
                            f"retry {next_attempt}/{max_retries} in {delay:.1f}s"
                        ),
                        worker_id=worker_id,
                        log_metadata={
                            "dead_worker":          dead_worker,
                            "retry_attempt":        next_attempt,
                            "max_retries":          max_retries,
                            "retry_delay_seconds":  round(delay, 2),
                        },
                    ))
                await session.commit()
            except Exception as e:
                await session.rollback()
                raise RuntimeError(f"DB write failed for job {job_id_str}: {e}") from e

        if not claimed:
            log.info(
                "reaper: job %s already claimed by another actor — skipping",
                job_id_str,
                extra={"worker_id": worker_id, "job_id": job_id_str},
            )
            return

        # Re-enqueue via jobs:scheduled; scheduler will promote when delay elapses.
        await rdb.get_redis().zadd("jobs:scheduled", {job_id_str: retry_at})
        log.warning(
            "reaper: reaped job %s (dead worker '%s') — retry %d/%d in %.1fs",
            job_id_str, dead_worker, next_attempt, max_retries, delay,
            extra={"worker_id": worker_id, "job_id": job_id_str},
        )

    else:
        # Retries exhausted — mark failed permanently.
        claimed = False
        async with AsyncSessionLocal() as session:
            try:
                result = await session.execute(
                    update(Job)
                    .where(Job.id == job_id, Job.status == "processing")
                    .values(
                        status="failed",
                        last_error=(
                            f"reaped: worker '{dead_worker}' stopped heartbeating; "
                            f"all {max_retries} retries exhausted"
                        ),
                        completed_at=func.now(),
                        worker_id=None,
                        worker_heartbeat_at=None,
                    )
                )
                if result.rowcount > 0:
                    claimed = True
                    session.add(JobLog(
                        job_id=job_id,
                        log_level="error",
                        status="failed",
                        message=(
                            f"reaped: worker '{dead_worker}' stopped heartbeating — "
                            f"all {max_retries} retries exhausted; marked failed"
                        ),
                        worker_id=worker_id,
                        log_metadata={
                            "dead_worker": dead_worker,
                            "max_retries": max_retries,
                        },
                    ))
                await session.commit()
            except Exception as e:
                await session.rollback()
                raise RuntimeError(f"DB write failed for job {job_id_str}: {e}") from e

        if not claimed:
            log.info(
                "reaper: job %s already claimed by another actor — skipping",
                job_id_str,
                extra={"worker_id": worker_id, "job_id": job_id_str},
            )
            return

        log.error(
            "reaper: permanently failed job %s (dead worker '%s') — %d retries exhausted",
            job_id_str, dead_worker, max_retries,
            extra={"worker_id": worker_id, "job_id": job_id_str},
        )


# =============================================================================
# Scheduler task
# =============================================================================

async def run_scheduler(worker_id: str, shutdown: asyncio.Event) -> None:
    """
    Wakes every scheduler_interval_seconds and promotes due jobs from
    jobs:scheduled into jobs:queue via an atomic Lua script.
    """
    settings = get_settings()
    log.info(
        "scheduler task started (interval=%ds)",
        settings.scheduler_interval_seconds,
        extra={"worker_id": worker_id},
    )

    while not shutdown.is_set():
        try:
            promoted = await _promote_due_jobs(worker_id)
            if promoted:
                log.info(
                    "scheduler: promoted %d job(s) to queue",
                    promoted,
                    extra={"worker_id": worker_id},
                )
        except Exception as e:
            log.error(
                "scheduler cycle failed: %s",
                e,
                extra={"worker_id": worker_id},
                exc_info=True,
            )

        await _interruptible_sleep(settings.scheduler_interval_seconds, shutdown)

    log.info("scheduler task stopped", extra={"worker_id": worker_id})


async def _promote_due_jobs(worker_id: str) -> int:
    now_ts = time.time()
    now_ms = int(now_ts * 1000)

    due_ids: list[str] = await rdb.get_redis().zrangebyscore(
        "jobs:scheduled", "-inf", now_ts, start=0, num=100
    )
    if not due_ids:
        return 0

    log.debug(
        "scheduler: %d job(s) eligible for promotion",
        len(due_ids),
        extra={"worker_id": worker_id},
    )

    promoted = 0
    for job_id_str in due_ids:
        try:
            if await _promote_one(job_id_str, now_ms, worker_id):
                promoted += 1
        except Exception as e:
            log.error(
                "scheduler: failed to promote job %s: %s",
                job_id_str,
                e,
                extra={"worker_id": worker_id, "job_id": job_id_str},
                exc_info=True,
            )
    return promoted


async def _promote_one(job_id_str: str, now_ms: int, worker_id: str) -> bool:
    """Move one due job from jobs:scheduled → jobs:queue. Returns True if promoted."""

    # ----------------------------------------------------------------
    # Phase 1 — load job data.
    # Extract to plain Python and COMMIT the implicit SELECT transaction
    # so no ROLLBACK appears in PG logs.
    # ----------------------------------------------------------------
    job_data: dict | None = None
    async with AsyncSessionLocal() as session:
        try:
            job = await session.get(Job, uuid.UUID(job_id_str))
            if job is not None:
                job_data = {
                    "id":           job.id,
                    "priority":     job.priority,
                    "job_type":     job.job_type,
                    "scheduled_at": job.scheduled_at,
                    "status":       job.status,
                }
            await session.commit()
        except Exception as e:
            await session.rollback()
            raise RuntimeError(f"DB read failed for job {job_id_str}: {e}") from e

    if job_data is None:
        # Orphaned ZSET entry — row was deleted after we read the sorted set.
        await rdb.get_redis().zrem("jobs:scheduled", job_id_str)
        log.warning(
            "scheduler: orphaned entry for job %s removed from ZSET",
            job_id_str,
            extra={"worker_id": worker_id, "job_id": job_id_str},
        )
        return False

    # ----------------------------------------------------------------
    # Phase 2 — atomic Redis move (ZREM jobs:scheduled → ZADD jobs:queue).
    # Returns False if a concurrent scheduler or cancel already handled it.
    # ----------------------------------------------------------------
    score = rdb.priority_score(job_data["priority"], now_ms)
    moved = await rdb.promote_scheduled_job(job_id_str, score)
    if not moved:
        log.debug(
            "scheduler: job %s already removed from scheduled set — skipping",
            job_id_str,
            extra={"worker_id": worker_id, "job_id": job_id_str},
        )
        return False

    # ----------------------------------------------------------------
    # Phase 3 — update Postgres (fresh session, always commit).
    # WHERE covers 'scheduled' (future-dated submission) AND 'pending'
    # (retry-backoff jobs placed here by _on_failure / reaper).
    # ----------------------------------------------------------------
    async with AsyncSessionLocal() as session:
        try:
            await session.execute(
                update(Job)
                .where(Job.id == job_data["id"], Job.status.in_(["scheduled", "pending"]))
                .values(status="pending", enqueued_at=func.now())
            )
            session.add(JobLog(
                job_id=job_data["id"],
                log_level="info",
                status="pending",
                message="promoted from scheduled set to pending queue",
                worker_id=worker_id,
                log_metadata={
                    "priority":     job_data["priority"],
                    "queue_score":  score,
                    "scheduled_at": (
                        job_data["scheduled_at"].isoformat()
                        if job_data["scheduled_at"] else None
                    ),
                },
            ))
            await session.commit()
        except Exception as e:
            await session.rollback()
            raise RuntimeError(f"DB write failed after Redis promotion of {job_id_str}: {e}") from e

    log.info(
        "scheduler: promoted job %s (type=%s priority=%d score=%.0f)",
        job_id_str,
        job_data["job_type"],
        job_data["priority"],
        score,
        extra={
            "worker_id": worker_id,
            "job_id":    job_id_str,
            "job_type":  job_data["job_type"],
        },
    )
    return True
