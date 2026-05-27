from __future__ import annotations

import json
from datetime import datetime

import redis.asyncio as aioredis

from src.core.config import get_settings

# ---------------------------------------------------------------------------
# Lua scripts
# ---------------------------------------------------------------------------

# Atomic job pickup: pop from priority queue and immediately acquire an
# exclusive ownership lock. Both operations execute as one indivisible unit.
#
# KEYS[1] = "jobs:queue"
# ARGV[1] = worker_id  (stored as lock value for safe release)
# ARGV[2] = lock TTL in milliseconds
_PICKUP_LUA = """\
local entry = redis.call('ZPOPMIN', KEYS[1], 1)
if #entry == 0 then return nil end
local job_id = entry[1]
local score  = entry[2]
local ok = redis.call('SET', 'jobs:lock:' .. job_id, ARGV[1], 'NX', 'PX', ARGV[2])
if not ok then
    redis.call('ZADD', KEYS[1], score, job_id)
    return {false, 'LOCKED'}
end
return {job_id, 'OK'}
"""

# Safe lock release: only DEL if the caller still owns the lock.
# Prevents a slow worker from evicting a lock re-acquired by the reaper.
#
# KEYS[1] = "jobs:lock:{job_id}"
# ARGV[1] = worker_id
_RELEASE_LUA = """\
local owner = redis.call('GET', KEYS[1])
if owner == ARGV[1] then
    redis.call('DEL', KEYS[1])
    return 1
end
return 0
"""

# Atomic scheduler promotion: move a job from jobs:scheduled to jobs:queue.
# Returns 1 if the move occurred, 0 if the job was no longer in the scheduled
# set (already moved by a concurrent scheduler instance or removed by a cancel).
#
# KEYS[1] = "jobs:scheduled"
# KEYS[2] = "jobs:queue"
# ARGV[1] = job_id
# ARGV[2] = priority queue score (float as string)
_PROMOTE_LUA = """\
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
if removed == 0 then return 0 end
redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
return 1
"""

# ---------------------------------------------------------------------------
# Module-level pool + client (created on first call to get_redis())
# ---------------------------------------------------------------------------

_pool: aioredis.ConnectionPool | None = None
_client: aioredis.Redis | None = None
_pickup_script = None   # redis.asyncio.client.Script
_release_script = None  # redis.asyncio.client.Script
_promote_script = None  # redis.asyncio.client.Script


def get_redis() -> aioredis.Redis:
    """
    Return the module-level Redis client backed by a shared connection pool.
    The pool, client, and Lua scripts are all created on the first call.
    """
    global _pool, _client, _pickup_script, _release_script, _promote_script
    if _client is None:
        settings = get_settings()
        _pool = aioredis.ConnectionPool.from_url(
            settings.redis_url,
            max_connections=20,
            decode_responses=True,  # all responses come back as str, not bytes
        )
        _client = aioredis.Redis(connection_pool=_pool)
        _pickup_script = _client.register_script(_PICKUP_LUA)
        _release_script = _client.register_script(_RELEASE_LUA)
        _promote_script = _client.register_script(_PROMOTE_LUA)
    return _client


async def close() -> None:
    """Disconnect the pool. Call once during application shutdown."""
    global _pool, _client, _pickup_script, _release_script, _promote_script
    if _pool is not None:
        await _pool.disconnect()
    _pool = None
    _client = None
    _pickup_script = None
    _release_script = None
    _promote_script = None


# ---------------------------------------------------------------------------
# Priority-queue operations
# ---------------------------------------------------------------------------

def priority_score(priority: int, enqueue_ts_ms: int) -> float:
    """
    score = -(priority × 10^12) + enqueue_timestamp_ms

    Produces non-overlapping priority tiers; within the same tier, jobs are
    ordered FIFO (lowest score = oldest = popped first by ZPOPMIN).
    """
    return float(-(priority * 10**12) + enqueue_ts_ms)


async def enqueue_job(job_id: str, priority: int, enqueue_ts_ms: int) -> None:
    """ZADD jobs:queue with the composite priority score."""
    score = priority_score(priority, enqueue_ts_ms)
    await get_redis().zadd("jobs:queue", {job_id: score})


async def enqueue_scheduled(job_id: str, scheduled_at_unix: float) -> None:
    """ZADD jobs:scheduled — score is the Unix timestamp when the job should run."""
    await get_redis().zadd("jobs:scheduled", {job_id: scheduled_at_unix})


async def pickup_job(worker_id: str, lock_ttl_ms: int) -> str | None:
    """
    Atomically pop the highest-priority job from jobs:queue and acquire its lock.

    Returns the job_id string on success.
    Returns None when the queue is empty or the job was locked by another actor.

    Lua return codes:
      nil           → queue was empty
      [nil,'LOCKED']→ another actor already holds the lock (re-enqueued safely)
      [job_id,'OK'] → successfully claimed
    """
    get_redis()  # ensure pool + scripts are initialised
    result = await _pickup_script(
        keys=["jobs:queue"],
        args=[worker_id, str(lock_ttl_ms)],
    )
    if result is None:
        return None          # empty queue
    job_id, status = result
    if status != "OK":
        return None          # LOCKED — skip this poll cycle
    return job_id


async def release_lock(job_id: str, worker_id: str) -> None:
    """Release the job lock only if worker_id still owns it."""
    get_redis()  # ensure scripts are initialised
    await _release_script(
        keys=[f"jobs:lock:{job_id}"],
        args=[worker_id],
    )


# ---------------------------------------------------------------------------
# Worker heartbeat
# ---------------------------------------------------------------------------

async def set_heartbeat(
    worker_id: str,
    job_id: str,
    started_at: datetime,
    ttl_seconds: int,
) -> None:
    value = json.dumps({"job_id": job_id, "started_at": started_at.isoformat()})
    await get_redis().set(f"worker:{worker_id}:heartbeat", value, ex=ttl_seconds)


# ---------------------------------------------------------------------------
# Cancellation signal
# ---------------------------------------------------------------------------

async def set_cancel_signal(job_id: str, timeout_seconds: int) -> None:
    """Set jobs:cancel:{job_id} — worker checks this at every yield point."""
    await get_redis().set(f"jobs:cancel:{job_id}", "1", ex=timeout_seconds)


async def check_cancel(job_id: str) -> bool:
    return bool(await get_redis().exists(f"jobs:cancel:{job_id}"))


async def delete_cancel(job_id: str) -> None:
    await get_redis().delete(f"jobs:cancel:{job_id}")


# ---------------------------------------------------------------------------
# Idempotency fast-path
# ---------------------------------------------------------------------------

async def set_idempotency(key: str, job_id: str, ttl_seconds: int) -> bool:
    """
    SET jobs:idem:{key} {job_id} NX EX {ttl}.
    Returns True if this was the first submission (key was new).
    Returns False if the key already existed (duplicate).
    """
    result = await get_redis().set(f"jobs:idem:{key}", job_id, nx=True, ex=ttl_seconds)
    return result is not None


async def get_idempotency(key: str) -> str | None:
    return await get_redis().get(f"jobs:idem:{key}")


# ---------------------------------------------------------------------------
# Scheduler promotion
# ---------------------------------------------------------------------------

async def promote_scheduled_job(job_id: str, score: float) -> bool:
    """
    Atomically move job_id from jobs:scheduled to jobs:queue with the given score.

    Returns True  if the job was in jobs:scheduled and was successfully moved.
    Returns False if the job was no longer in jobs:scheduled (concurrent cancel
    or another scheduler instance already handled it).
    """
    get_redis()  # ensure scripts are initialised
    result = await _promote_script(
        keys=["jobs:scheduled", "jobs:queue"],
        args=[job_id, str(score)],
    )
    return bool(result)
