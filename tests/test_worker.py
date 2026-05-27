"""
Worker processor tests.

Covers:
  - Backoff formula bounds (pure unit tests, no DB or Redis)
  - SPEC TEST 2: job completion flow (email handler mock → completed, result stored)
  - SPEC TEST 3: failure → retry → permanent failure chain
  - poll_once() happy paths via the batch handler (completes instantly with
    empty/small item lists — no real asyncio.sleep cost)
  - Failure → retry state transitions
  - Max-retries exhaustion → permanent failure
  - Unknown job_type → immediate failure
  - Empty payload handling
  - Priority ordering (higher-priority job dequeued first)
  - FIFO ordering within same priority
  - Redis lock released after success
  - Cancellation via Redis cancel signal (batch and non-batch)
  - Timeout enforcement (asyncio.wait_for wraps every handler)
  - JobLog.status field correctness on transitions
  - JobResult row persisted after completion

The `db`, `enqueue_job`, and `fake_redis` fixtures come from conftest.py.
"""
from __future__ import annotations

import asyncio
import random
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import select

from src.db.models import Job, JobLog, JobResult
from src.worker.processor import JobProcessor
import src.core.redis as rdb


# ===========================================================================
# Backoff formula — pure unit tests, no fixtures required
# ===========================================================================

class TestBackoffFormula:
    """
    Mirrors the formula used in JobProcessor._on_failure:
        delay = random.uniform(0, min(base * 2**retry_count, cap))
    """

    @staticmethod
    def _delay(retry_count: int, base: float = 2.0, cap: float = 60.0) -> float:
        return random.uniform(0.0, min(base * (2 ** retry_count), cap))

    def test_first_attempt_bounded_by_base(self):
        for _ in range(100):
            d = self._delay(retry_count=0)
            assert 0.0 <= d <= 2.0

    def test_second_attempt_bounded_by_2x_base(self):
        for _ in range(100):
            d = self._delay(retry_count=1)
            assert 0.0 <= d <= 4.0

    def test_third_attempt_bounded_by_4x_base(self):
        for _ in range(100):
            d = self._delay(retry_count=2)
            assert 0.0 <= d <= 8.0

    def test_high_retry_count_capped_at_cap(self):
        for _ in range(100):
            d = self._delay(retry_count=20)
            assert 0.0 <= d <= 60.0

    def test_delay_always_non_negative(self):
        for retry_count in range(10):
            for _ in range(20):
                assert self._delay(retry_count) >= 0.0

    def test_cap_prevents_unbounded_growth(self):
        """base * 2^10 = 2048 — cap must bring it back to 60."""
        for _ in range(50):
            d = self._delay(retry_count=10, base=2.0, cap=60.0)
            assert d <= 60.0

    def test_zero_base_gives_zero_delay(self):
        for _ in range(20):
            assert self._delay(retry_count=5, base=0.0) == 0.0


# ===========================================================================
# SPEC TEST 2 — job completion flow
# ===========================================================================

async def test_2_job_completion_flow(db, enqueue_job):
    """
    Spec test 2: submit an email job → poll_once() picks it up → status
    transitions pending → processing → completed; result is stored; worker
    fields are populated; a JobResult row exists.
    """
    job = await enqueue_job(
        job_type="email",
        payload={"recipient": "spec2@example.com"},
        max_retries=3,
    )
    assert job.status == "pending"

    fast_email = AsyncMock(return_value={"message_id": "msg-spec2", "recipient": "spec2@example.com"})
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"email": fast_email}):
        proc = JobProcessor(worker_id="w-spec2")
        found = await proc.poll_once()

    assert found is True
    await db.refresh(job)

    # Status must be completed.
    assert job.status == "completed"

    # Timestamps must be set.
    assert job.started_at is not None
    assert job.completed_at is not None
    assert job.started_at <= job.completed_at

    # Worker field must record who processed it.
    assert job.worker_id == "w-spec2"

    # Result must be stored on the job row.
    assert job.result is not None
    assert job.result["message_id"] == "msg-spec2"

    # A JobResult row must exist in the dedicated table.
    result_row = await db.scalar(select(JobResult).where(JobResult.job_id == job.id))
    assert result_row is not None

    # Log must record the completed transition.
    logs = (await db.scalars(
        select(JobLog).where(JobLog.job_id == job.id)
    )).all()
    statuses = {lg.status for lg in logs if lg.status is not None}
    assert "completed" in statuses


# ===========================================================================
# SPEC TEST 3 — failure → retry → permanent failure
# ===========================================================================

async def test_3_failure_and_retry_and_permanent_failure(db, enqueue_job):
    """
    Spec test 3: a handler that always raises should cycle through all
    available retries and ultimately land in 'failed' with retry_count
    equal to max_retries.
    """
    max_retries = 2
    job = await enqueue_job(job_type="batch", max_retries=max_retries, payload={"items": []})
    boom = AsyncMock(side_effect=RuntimeError("spec3 permanent error"))

    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": boom}):
        proc = JobProcessor(worker_id="w-spec3")

        # Attempt 1: fails, retry_count → 1, status → pending (retry scheduled).
        await proc.poll_once()
        await db.refresh(job)
        assert job.status == "pending"
        assert job.retry_count == 1
        assert "spec3 permanent error" in (job.last_error or "")

        # Re-enqueue for retry (the processor puts it in jobs:scheduled;
        # promote it manually so poll_once can pick it up again).
        await rdb.enqueue_job(str(job.id), job.priority, 0)

        # Attempt 2: fails again, retry_count → 2, still pending.
        await proc.poll_once()
        await db.refresh(job)
        assert job.status == "pending"
        assert job.retry_count == 2

        # Re-enqueue one more time.
        await rdb.enqueue_job(str(job.id), job.priority, 0)

        # Attempt 3: retries exhausted → permanent failure.
        await proc.poll_once()
        await db.refresh(job)

    assert job.status == "failed"
    assert job.retry_count == max_retries   # permanent-fail path does not increment
    assert job.completed_at is not None
    assert "spec3 permanent error" in (job.last_error or "")

    # Log must record the failed transition.
    logs = (await db.scalars(
        select(JobLog).where(JobLog.job_id == job.id)
    )).all()
    statuses = {lg.status for lg in logs if lg.status is not None}
    assert "failed" in statuses
    assert "pending" in statuses  # at least one retry log


# ===========================================================================
# poll_once — queue empty
# ===========================================================================

async def test_poll_once_returns_false_on_empty_queue(db):
    proc = JobProcessor(worker_id="w-empty")
    found = await proc.poll_once()
    assert found is False


# ===========================================================================
# Happy path — batch handler (completes in < 1 s)
# ===========================================================================

async def test_batch_job_empty_items_completes(db, enqueue_job):
    job = await enqueue_job(job_type="batch", payload={"items": []})

    proc = JobProcessor(worker_id="w-happy")
    found = await proc.poll_once()

    assert found is True
    await db.refresh(job)
    assert job.status == "completed"
    assert job.result["processed"] == 0
    assert job.result["successful"] == 0
    assert job.result["failed"] == 0
    assert job.result["summary"] == []
    assert job.result["errors"] == []
    assert job.completed_at is not None
    assert job.started_at is not None


async def test_batch_job_with_items_sets_progress_100(db, enqueue_job):
    job = await enqueue_job(job_type="batch", payload={"items": ["a", "b", "c"]})

    proc = JobProcessor(worker_id="w-progress")
    await proc.poll_once()

    await db.refresh(job)
    assert job.status == "completed"
    assert job.result["processed"] == 3
    assert job.result["successful"] == 3
    assert job.result["failed"] == 0
    assert job.result["summary"] == ["a", "b", "c"]
    assert job.result["errors"] == []
    assert job.progress_pct == 100


async def test_completed_job_has_no_redis_lock(db, enqueue_job, fake_redis):
    job = await enqueue_job(job_type="batch", payload={"items": []})
    proc = JobProcessor(worker_id="w-lock-check")
    await proc.poll_once()

    lock_key = f"jobs:lock:{job.id}"
    assert await fake_redis.get(lock_key) is None


async def test_poll_once_returns_true_when_job_found(db, enqueue_job):
    await enqueue_job(job_type="batch", payload={"items": []})
    proc = JobProcessor(worker_id="w-true")
    found = await proc.poll_once()
    assert found is True


# ===========================================================================
# JobResult row — persisted after completion
# ===========================================================================

async def test_result_row_stored_after_completion(db, enqueue_job):
    """After a successful batch run a JobResult row must exist in the DB."""
    job = await enqueue_job(job_type="batch", payload={"items": ["x", "y"]})
    proc = JobProcessor(worker_id="w-result-row")
    await proc.poll_once()

    await db.refresh(job)
    assert job.status == "completed"

    result_row = await db.scalar(select(JobResult).where(JobResult.job_id == job.id))
    assert result_row is not None
    assert result_row.output is not None


# ===========================================================================
# Edge case — empty payload (missing 'items' key)
# ===========================================================================

async def test_batch_missing_items_key_treated_as_empty(db, enqueue_job):
    """batch handler defaults payload.get('items', []) → no crash, 0 processed."""
    job = await enqueue_job(job_type="batch", payload={})

    proc = JobProcessor(worker_id="w-no-items")
    await proc.poll_once()

    await db.refresh(job)
    assert job.status == "completed"
    assert job.result["processed"] == 0
    assert job.result["successful"] == 0
    assert job.result["summary"] == []
    assert job.result["errors"] == []


# ===========================================================================
# Failure → retry
# ===========================================================================

async def test_handler_exception_increments_retry_count(db, enqueue_job):
    job = await enqueue_job(job_type="batch", max_retries=3, payload={"items": []})

    boom = AsyncMock(side_effect=RuntimeError("simulated failure"))
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": boom}):
        proc = JobProcessor(worker_id="w-retry")
        await proc.poll_once()

    await db.refresh(job)
    assert job.status == "pending"       # back in queue for retry
    assert job.retry_count == 1
    assert "simulated failure" in (job.last_error or "")


async def test_handler_exception_schedules_retry_in_redis(db, enqueue_job, fake_redis):
    job = await enqueue_job(job_type="batch", max_retries=2, payload={"items": []})

    boom = AsyncMock(side_effect=RuntimeError("boom"))
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": boom}):
        proc = JobProcessor(worker_id="w-retry-redis")
        await proc.poll_once()

    # After failure-with-retry the job should be in jobs:scheduled ZSET,
    # not in jobs:queue (the scheduler will promote it after the backoff).
    assert await fake_redis.zcard("jobs:scheduled") == 1
    assert await fake_redis.zcard("jobs:queue") == 0


async def test_retry_clears_worker_fields(db, enqueue_job):
    job = await enqueue_job(job_type="batch", max_retries=2, payload={"items": []})

    boom = AsyncMock(side_effect=RuntimeError("oops"))
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": boom}):
        proc = JobProcessor(worker_id="w-fields")
        await proc.poll_once()

    await db.refresh(job)
    assert job.status == "pending"
    assert job.worker_id is None
    assert job.started_at is None
    assert job.completed_at is None
    assert job.worker_heartbeat_at is None


# ===========================================================================
# Max retries exhausted → permanent failure
# ===========================================================================

async def test_max_retries_zero_fails_immediately(db, enqueue_job):
    job = await enqueue_job(job_type="batch", max_retries=0, payload={"items": []})

    boom = AsyncMock(side_effect=RuntimeError("always fails"))
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": boom}):
        proc = JobProcessor(worker_id="w-maxretry")
        await proc.poll_once()

    await db.refresh(job)
    assert job.status == "failed"
    assert "always fails" in (job.last_error or "")
    assert job.completed_at is not None


async def test_max_retries_exhausted_job_not_in_scheduled(db, enqueue_job, fake_redis):
    job = await enqueue_job(job_type="batch", max_retries=0, payload={"items": []})

    boom = AsyncMock(side_effect=RuntimeError("done"))
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": boom}):
        proc = JobProcessor(worker_id="w-noschedule")
        await proc.poll_once()

    # Permanently failed jobs should not be re-scheduled.
    assert await fake_redis.zcard("jobs:scheduled") == 0
    assert await fake_redis.zcard("jobs:queue") == 0


# ===========================================================================
# Unknown job_type → ValueError → immediate failure (max_retries=0)
# ===========================================================================

async def test_unknown_job_type_with_no_retries_fails(db, enqueue_job):
    job = await enqueue_job(job_type="totally_unknown", max_retries=0)

    proc = JobProcessor(worker_id="w-unknown")
    found = await proc.poll_once()

    assert found is True
    await db.refresh(job)
    assert job.status == "failed"
    assert "totally_unknown" in (job.last_error or "")


async def test_unknown_job_type_with_retries_goes_pending(db, enqueue_job):
    """With retries available the job re-enters pending, not failed."""
    job = await enqueue_job(job_type="no_such_handler", max_retries=2)

    proc = JobProcessor(worker_id="w-unknown-retry")
    await proc.poll_once()

    await db.refresh(job)
    assert job.status == "pending"
    assert job.retry_count == 1


# ===========================================================================
# Priority ordering — higher-priority job dequeued first
# ===========================================================================

async def test_higher_priority_job_processed_first(db, enqueue_job):
    """
    Redis score = -(priority × 10^12) + ts_ms.
    ZPOPMIN always pops the lowest (most-negative) score → highest priority.
    """
    low  = await enqueue_job(job_type="batch", priority=1,  payload={"items": []})
    high = await enqueue_job(job_type="batch", priority=10, payload={"items": []})

    proc = JobProcessor(worker_id="w-priority")
    await proc.poll_once()  # should pick up `high`

    await db.refresh(high)
    await db.refresh(low)
    assert high.status == "completed"
    assert low.status == "pending"


async def test_fifo_within_same_priority(db, enqueue_job):
    """
    Two jobs with the same priority must be dequeued in submission order
    (FIFO). The score formula uses +enqueue_timestamp_ms so earlier
    submissions have a lower score and are popped first.
    """
    import time
    first  = await enqueue_job(job_type="batch", priority=5, payload={"items": []})
    # Small sleep to ensure different timestamps.
    await asyncio.sleep(0.01)
    second = await enqueue_job(job_type="batch", priority=5, payload={"items": []})

    proc = JobProcessor(worker_id="w-fifo")
    await proc.poll_once()

    await db.refresh(first)
    await db.refresh(second)
    assert first.status == "completed"
    assert second.status == "pending"


# ===========================================================================
# Concurrent claim — second poll_once on an already-claimed job is a no-op
# ===========================================================================

async def test_second_processor_cannot_claim_same_job(db, enqueue_job):
    """
    After proc1 picks the job, there is nothing left in the queue for proc2.
    """
    await enqueue_job(job_type="batch", payload={"items": []})

    proc1 = JobProcessor(worker_id="w-first")
    proc2 = JobProcessor(worker_id="w-second")

    found1 = await proc1.poll_once()
    found2 = await proc2.poll_once()

    assert found1 is True
    assert found2 is False   # queue was emptied by proc1


# ===========================================================================
# Cancellation — worker honours the Redis cancel signal
# ===========================================================================

async def test_cancel_signal_before_first_item_cancels_batch(db, enqueue_job, fake_redis):
    """
    Setting jobs:cancel:{id} in Redis before the processor runs causes the
    batch handler to raise CancelledError on the first cancel_check() call,
    which transitions the job to 'cancelled'.
    """
    job = await enqueue_job(job_type="batch", payload={"items": ["a", "b", "c"]})

    # Plant the cancel signal — processor will see it at the first item boundary.
    await fake_redis.set(f"jobs:cancel:{job.id}", "1", ex=300)

    proc = JobProcessor(worker_id="w-cancel")
    found = await proc.poll_once()

    assert found is True
    await db.refresh(job)
    assert job.status == "cancelled"
    assert job.completed_at is not None


async def test_cancel_signal_clears_cancel_key(db, enqueue_job, fake_redis):
    """After the job is cancelled, the Redis cancel key must be deleted."""
    job = await enqueue_job(job_type="batch", payload={"items": ["x"]})
    await fake_redis.set(f"jobs:cancel:{job.id}", "1", ex=300)

    proc = JobProcessor(worker_id="w-cancel-clean")
    await proc.poll_once()

    assert await fake_redis.exists(f"jobs:cancel:{job.id}") == 0


async def test_cancel_signal_on_non_batch_job(db, enqueue_job, fake_redis):
    """
    For non-batch handlers the cancel check runs after the handler returns.
    If the signal is set before the handler is called, the post-handler check
    raises CancelledError and the job is marked cancelled.
    """
    job = await enqueue_job(job_type="email", payload={"recipient": "a@b.com"})
    await fake_redis.set(f"jobs:cancel:{job.id}", "1", ex=300)

    # Patch email handler to return immediately (no real sleep).
    fast_email = AsyncMock(return_value={"message_id": "msg-test", "recipient": "a@b.com"})
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"email": fast_email}):
        proc = JobProcessor(worker_id="w-cancel-nonbatch")
        await proc.poll_once()

    await db.refresh(job)
    assert job.status == "cancelled"


# ===========================================================================
# Timeout enforcement — asyncio.wait_for wraps _dispatch
# ===========================================================================

async def test_job_times_out_and_fails_when_max_retries_zero(db, enqueue_job):
    """
    A job with timeout_seconds=1 and a handler that never returns should be
    killed and immediately marked 'failed' when max_retries=0.
    """
    job = await enqueue_job(
        job_type="batch",
        max_retries=0,
        timeout_seconds=1,
        payload={"items": []},
    )

    async def _forever(payload, **kwargs):
        await asyncio.sleep(9999)
        return {}

    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": _forever}):
        proc = JobProcessor(worker_id="w-timeout")
        await proc.poll_once()

    await db.refresh(job)
    assert job.status == "failed"
    assert "timed out" in (job.last_error or "").lower()
    assert job.completed_at is not None


async def test_job_times_out_and_retries_when_retries_remain(db, enqueue_job):
    """
    A timed-out job with remaining retries should go back to 'pending',
    not straight to 'failed'.
    """
    job = await enqueue_job(
        job_type="batch",
        max_retries=2,
        timeout_seconds=1,
        payload={"items": []},
    )

    async def _forever(payload, **kwargs):
        await asyncio.sleep(9999)
        return {}

    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": _forever}):
        proc = JobProcessor(worker_id="w-timeout-retry")
        await proc.poll_once()

    await db.refresh(job)
    assert job.status == "pending"
    assert job.retry_count == 1
    assert "timed out" in (job.last_error or "").lower()


# ===========================================================================
# JobLog status field — verify transition logs carry the right status
# ===========================================================================

async def test_success_log_has_status_completed(db, enqueue_job):
    job = await enqueue_job(job_type="batch", payload={"items": []})
    proc = JobProcessor(worker_id="w-logcheck")
    await proc.poll_once()

    logs = (await db.scalars(
        select(JobLog).where(JobLog.job_id == job.id)
    )).all()
    statuses = {lg.status for lg in logs if lg.status is not None}
    assert "completed" in statuses


async def test_failure_log_has_status_pending_when_retrying(db, enqueue_job):
    job = await enqueue_job(job_type="batch", max_retries=1, payload={"items": []})
    boom = AsyncMock(side_effect=RuntimeError("oops"))
    with patch.dict("src.worker.processor.HANDLER_REGISTRY", {"batch": boom}):
        proc = JobProcessor(worker_id="w-logcheck-retry")
        await proc.poll_once()

    logs = (await db.scalars(
        select(JobLog).where(JobLog.job_id == job.id)
    )).all()
    statuses = {lg.status for lg in logs if lg.status is not None}
    assert "pending" in statuses
