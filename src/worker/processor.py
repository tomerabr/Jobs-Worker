from __future__ import annotations

import asyncio
import json
import logging
import random
import time
import uuid
from contextlib import suppress
from datetime import datetime, timezone

from sqlalchemy import func, update

from src.core import redis as rdb
from src.core.config import get_settings
from src.db.database import AsyncSessionLocal
from src.db.models import Job, JobLog, JobResult
from src.worker.handlers import HANDLER_REGISTRY

logger = logging.getLogger("worker.processor")


class JobProcessor:
    """
    Dequeues jobs from Redis, claims them in PostgreSQL via optimistic concurrency,
    executes the appropriate handler, and persists the outcome.
    """

    def __init__(self, worker_id: str) -> None:
        self.worker_id = worker_id
        self.settings = get_settings()

    # ------------------------------------------------------------------
    # Public: called by the polling loop
    # ------------------------------------------------------------------

    async def poll_once(self) -> bool:
        """
        Attempt to dequeue and fully process one job.

        Returns True  — a job was found in the queue (regardless of outcome).
        Returns False — the queue was empty; caller should apply a back-off sleep.
        """
        job_id_str = await rdb.pickup_job(self.worker_id, self.settings.job_lock_ttl_ms)
        if job_id_str is None:
            return False

        job_id = uuid.UUID(job_id_str)

        # Session 1: optimistic-concurrency claim.
        # WHERE status='pending' guards against the reaper: rowcount=0 means
        # another actor already owns this job.
        claimed = False
        async with AsyncSessionLocal() as session:
            try:
                result = await session.execute(
                    update(Job)
                    .where(Job.id == job_id, Job.status == "pending")
                    .values(
                        status="processing",
                        worker_id=self.worker_id,
                        started_at=func.now(),
                        worker_heartbeat_at=func.now(),
                    )
                )
                claimed = result.rowcount > 0
                if claimed:
                    session.add(JobLog(
                        job_id=job_id,
                        log_level="info",
                        status="processing",
                        message=f"claimed by worker {self.worker_id}",
                        worker_id=self.worker_id,
                    ))
                await session.commit()
            except Exception as e:
                await session.rollback()
                logger.error(
                    "failed to claim job %s: %s",
                    job_id_str, e,
                    extra={"worker_id": self.worker_id, "job_id": job_id_str},
                )
                await rdb.release_lock(job_id_str, self.worker_id)
                return True

        if not claimed:
            logger.warning(
                "lost optimistic claim for job %s — releasing lock",
                job_id_str,
                extra={"worker_id": self.worker_id, "job_id": job_id_str},
            )
            await rdb.release_lock(job_id_str, self.worker_id)
            return True

        # Session 2: load full job row.
        # Commit after SELECT so Postgres doesn't log a spurious ROLLBACK when
        # the session exits.  expire_on_commit=False keeps all attributes live
        # on the detached object throughout _execute.
        job: Job | None = None
        async with AsyncSessionLocal() as session:
            try:
                job = await session.get(Job, job_id)
                await session.commit()
            except Exception as e:
                await session.rollback()
                logger.error(
                    "failed to load job %s after claim: %s",
                    job_id_str, e,
                    extra={"worker_id": self.worker_id, "job_id": job_id_str},
                )
                await rdb.release_lock(job_id_str, self.worker_id)
                return True

        if job is None:
            # Defensive: row deleted between UPDATE and SELECT (should not happen).
            await rdb.release_lock(job_id_str, self.worker_id)
            return True

        await self._execute(job)
        return True

    # ------------------------------------------------------------------
    # Execution lifecycle
    # ------------------------------------------------------------------

    async def _execute(self, job: Job) -> None:
        job_id_str = str(job.id)
        t0 = time.monotonic()
        log_ctx = {
            "job_id":    job_id_str,
            "job_type":  job.job_type,
            "worker_id": self.worker_id,
        }
        logger.info("job started", extra=log_ctx)

        started_at = job.started_at or datetime.now(timezone.utc)
        heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(job_id_str, started_at)
        )

        try:
            result = await asyncio.wait_for(
                self._dispatch(job),
                timeout=float(job.timeout_seconds),
            )
            elapsed = time.monotonic() - t0
            await self._on_success(job, result, elapsed)
            logger.info("job completed in %.2fs", elapsed, extra=log_ctx)

        except asyncio.TimeoutError:
            elapsed = time.monotonic() - t0
            logger.warning(
                "job timed out after configured %ds (%.2fs elapsed)",
                job.timeout_seconds, elapsed,
                extra=log_ctx,
            )
            await self._on_failure(
                job,
                TimeoutError(f"timed out after {job.timeout_seconds}s"),
                elapsed,
            )

        except asyncio.CancelledError:
            logger.info("job cancelled", extra=log_ctx)
            await self._on_cancel(job)

        except Exception as exc:
            elapsed = time.monotonic() - t0
            logger.warning("job failed after %.2fs: %s", elapsed, exc, extra=log_ctx)
            await self._on_failure(job, exc, elapsed)

        finally:
            heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat_task
            await rdb.release_lock(job_id_str, self.worker_id)

    async def _dispatch(self, job: Job) -> dict:
        handler = HANDLER_REGISTRY.get(job.job_type)
        if handler is None:
            raise ValueError(f"No handler registered for job_type '{job.job_type}'")

        if job.job_type == "batch":
            # Inject progress + cancel callbacks so the handler can cooperate
            # with the processor without importing anything from it.
            return await handler(
                job.payload,
                progress_callback=lambda pct: self._update_progress(str(job.id), pct),
                cancel_check=lambda: rdb.check_cancel(str(job.id)),
            )

        # Non-batch handlers run to completion; check for a cancel signal that
        # arrived while they were sleeping (checked once, after the handler returns).
        result = await handler(job.payload)
        if await rdb.check_cancel(str(job.id)):
            raise asyncio.CancelledError()
        return result

    # ------------------------------------------------------------------
    # Terminal state transitions
    # ------------------------------------------------------------------

    async def _on_success(self, job: Job, result: dict, elapsed: float) -> None:
        final_pct = 100 if job.job_type == "batch" else job.progress_pct
        async with AsyncSessionLocal() as session:
            try:
                await session.execute(
                    update(Job)
                    .where(Job.id == job.id)
                    .values(
                        status="completed",
                        result=result,
                        completed_at=func.now(),
                        progress_pct=final_pct,
                    )
                )
                session.add(JobResult(
                    job_id=job.id,
                    output=result,
                    output_size_bytes=len(json.dumps(result, default=str).encode()),
                ))
                session.add(JobLog(
                    job_id=job.id,
                    log_level="info",
                    status="completed",
                    message=f"completed in {elapsed:.2f}s",
                    worker_id=self.worker_id,
                    log_metadata={"duration_ms": round(elapsed * 1000)},
                ))
                await session.commit()
            except Exception as e:
                await session.rollback()
                logger.error(
                    "failed to persist success for job %s: %s",
                    str(job.id), e,
                    extra={"worker_id": self.worker_id, "job_id": str(job.id)},
                )
                raise

    async def _on_failure(self, job: Job, exc: Exception, elapsed: float) -> None:
        error_msg = str(exc)
        should_retry = job.retry_count < job.max_retries

        if should_retry:
            # Full-jitter exponential backoff — no thundering herd.
            # retry_count is 0-indexed attempts already made.
            next_attempt = job.retry_count + 1
            delay = random.uniform(
                0.0,
                min(
                    self.settings.retry_base_seconds * (2 ** job.retry_count),
                    float(self.settings.retry_cap_seconds),
                ),
            )
            retry_at = time.time() + delay

            async with AsyncSessionLocal() as session:
                try:
                    await session.execute(
                        update(Job)
                        .where(Job.id == job.id)
                        .values(
                            status="pending",
                            retry_count=next_attempt,
                            last_error=error_msg,
                            started_at=None,
                            completed_at=None,
                            worker_id=None,
                            worker_heartbeat_at=None,
                        )
                    )
                    session.add(JobLog(
                        job_id=job.id,
                        log_level="warning",
                        status="pending",
                        message=(
                            f"attempt {next_attempt}/{job.max_retries} failed after "
                            f"{elapsed:.2f}s; retrying in {delay:.1f}s"
                        ),
                        worker_id=self.worker_id,
                        log_metadata={
                            "error":                error_msg,
                            "retry_attempt":        next_attempt,
                            "max_retries":          job.max_retries,
                            "retry_delay_seconds":  round(delay, 2),
                            "duration_ms":          round(elapsed * 1000),
                        },
                    ))
                    await session.commit()
                except Exception as e:
                    await session.rollback()
                    logger.error(
                        "failed to persist retry state for job %s: %s",
                        str(job.id), e,
                        extra={"worker_id": self.worker_id, "job_id": str(job.id)},
                    )
                    raise

            # Place in the scheduled ZSET; the scheduler promotes it when the
            # backoff window elapses.
            await rdb.get_redis().zadd("jobs:scheduled", {str(job.id): retry_at})
            logger.warning(
                "job %s failed (attempt %d/%d) — retry in %.1fs",
                str(job.id), next_attempt, job.max_retries, delay,
                extra={
                    "job_id":    str(job.id),
                    "job_type":  job.job_type,
                    "worker_id": self.worker_id,
                },
            )

        else:
            async with AsyncSessionLocal() as session:
                try:
                    await session.execute(
                        update(Job)
                        .where(Job.id == job.id)
                        .values(
                            status="failed",
                            last_error=error_msg,
                            completed_at=func.now(),
                        )
                    )
                    session.add(JobLog(
                        job_id=job.id,
                        log_level="error",
                        status="failed",
                        message=(
                            f"all {job.max_retries} retries exhausted after "
                            f"{elapsed:.2f}s — marked failed"
                        ),
                        worker_id=self.worker_id,
                        log_metadata={
                            "error":        error_msg,
                            "max_retries":  job.max_retries,
                            "duration_ms":  round(elapsed * 1000),
                        },
                    ))
                    await session.commit()
                except Exception as e:
                    await session.rollback()
                    logger.error(
                        "failed to persist failure state for job %s: %s",
                        str(job.id), e,
                        extra={"worker_id": self.worker_id, "job_id": str(job.id)},
                    )
                    raise

            logger.error(
                "job %s permanently failed — %d retries exhausted",
                str(job.id), job.max_retries,
                extra={
                    "job_id":    str(job.id),
                    "job_type":  job.job_type,
                    "worker_id": self.worker_id,
                },
            )

    async def _on_cancel(self, job: Job) -> None:
        async with AsyncSessionLocal() as session:
            try:
                await session.execute(
                    update(Job)
                    .where(Job.id == job.id)
                    .values(status="cancelled", completed_at=func.now())
                )
                session.add(JobLog(
                    job_id=job.id,
                    log_level="info",
                    status="cancelled",
                    message="job cancelled by external request",
                    worker_id=self.worker_id,
                ))
                await session.commit()
            except Exception as e:
                await session.rollback()
                logger.error(
                    "failed to persist cancellation for job %s: %s",
                    str(job.id), e,
                    extra={"worker_id": self.worker_id, "job_id": str(job.id)},
                )
                raise
        await rdb.delete_cancel(str(job.id))

    # ------------------------------------------------------------------
    # Per-job background heartbeat
    # ------------------------------------------------------------------

    async def _heartbeat_loop(self, job_id_str: str, started_at: datetime) -> None:
        """
        Refreshes the Redis heartbeat key AND Postgres worker_heartbeat_at every
        heartbeat_interval_seconds while the job executes.

        Uses a fresh session per tick.  Transient errors are logged and skipped —
        a single missed beat is tolerable inside the 45 s TTL window.
        """
        while True:
            await asyncio.sleep(self.settings.heartbeat_interval_seconds)
            try:
                await rdb.set_heartbeat(
                    self.worker_id,
                    job_id_str,
                    started_at,
                    self.settings.heartbeat_ttl_seconds,
                )
            except Exception as e:
                logger.warning(
                    "heartbeat Redis update failed for job %s: %s",
                    job_id_str, e,
                    extra={"worker_id": self.worker_id, "job_id": job_id_str},
                )

            async with AsyncSessionLocal() as session:
                try:
                    await session.execute(
                        update(Job)
                        .where(Job.id == uuid.UUID(job_id_str))
                        .values(worker_heartbeat_at=func.now())
                    )
                    await session.commit()
                except Exception as e:
                    await session.rollback()
                    logger.warning(
                        "heartbeat Postgres update failed for job %s: %s",
                        job_id_str, e,
                        extra={"worker_id": self.worker_id, "job_id": job_id_str},
                    )

    # ------------------------------------------------------------------
    # Progress update (called by the batch handler callback)
    # ------------------------------------------------------------------

    async def _update_progress(self, job_id_str: str, pct: int) -> None:
        async with AsyncSessionLocal() as session:
            try:
                await session.execute(
                    update(Job)
                    .where(Job.id == uuid.UUID(job_id_str))
                    .values(progress_pct=pct)
                )
                await session.commit()
            except Exception as e:
                await session.rollback()
                logger.warning(
                    "progress update failed for job %s (pct=%d): %s",
                    job_id_str, pct, e,
                    extra={"worker_id": self.worker_id, "job_id": job_id_str},
                )
