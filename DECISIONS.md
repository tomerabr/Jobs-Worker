# Design Decisions

---

## 1. Job Pickup Strategy

**Approach chosen:**
Fast and atomic dequeueing from Redis using a custom Lua script (combining ZPOPMIN with a SET NX transient lock), followed by a final validation against PostgreSQL using an optimistic UPDATE.

**Why:**
In a distributed environment where multiple workers poll the same queue, standard "check-then-act" operations suffer from race conditions, potentially leading to duplicate job processing. The Lua script executes within Redis as a single-threaded, atomic operation, ensuring only one worker can extract a specific job ID. To guarantee absolute data integrity, the worker immediately executes an Optimistic Concurrency Control (OCC) query in PostgreSQL, updating the job to processing only if its current status is still pending.

**Trade-offs:**

| What we gained | What we gave up |
|---|---|
| True atomicity — no duplicate executions | Redis becomes a single point of failure for the hot path |
| Sub-millisecond queue operations | Extra Redis round-trip (ZPOPMIN + SET NX) vs. pure Postgres `SKIP LOCKED` |
| Workers never need to poll Postgres for the next job | More moving parts to understand and debug |

A pure-Postgres `SELECT … FOR UPDATE SKIP LOCKED` approach was considered and is viable for lower throughput, but it does not support Redis-native priority scoring and would saturate connection pools under high concurrency.

---

## 2. Worker Crash Recovery

**Approach chosen:**
A short-TTL "Heartbeat" mechanism in Redis, constantly monitored by an isolated, background "Reaper" process running against the database.

**Why:**
If a worker suffers a hard crash, OOM kill, or network partition mid-execution, its job would remain stuck in the processing state forever (a "Zombie Job"). To prevent this, active workers emit a heartbeat to Redis every 15 seconds (setting a key with a 45-second TTL to tolerate minor network jitter). Concurrently, the Reaper wakes up every 30 seconds, scans PostgreSQL for processing jobs, and checks their corresponding worker heartbeats in Redis. If a heartbeat has expired, the Reaper releases the lock, writes an audit log, and safely requeues the job (or marks it as failed if retries are exhausted).

**What happens if a worker crashes mid-job:**
1. The worker's heartbeat key expires in Redis (≤ 45 s after last update).
2. Within 30 s the reaper's next cycle finds the job row: `status = 'processing' AND worker_heartbeat_at < NOW() - INTERVAL '45s'`.
3. The reaper atomically updates the row: `retry_count + 1`.
   - If `retry_count < max_retries`: status → `pending`, compute backoff, re-add job ID to `jobs:queue` ZSET with a delayed score (or `jobs:scheduled` if backoff > 0), update `enqueued_at`.
   - If `retry_count >= max_retries`: status → `failed`, write a log entry explaining the cause.
4. The crashed worker's lock key (`jobs:lock:{job_id}`) expires on its own TTL; no manual cleanup is needed.

Total worst-case recovery time: heartbeat TTL (45 s) + reaper interval (30 s) = **≤ 75 seconds**.

---

## 3. Priority Queue Implementation

**Approach chosen:**
Redis Sorted Set (`ZSET`) with composite score:

```
score = -(priority × 10¹²) + enqueue_timestamp_ms
```

`ZPOPMIN` dequeues the lowest score = highest priority, oldest enqueue time.

**Why:**
ZSET operations are O(log N) regardless of queue depth. The composite score encodes both priority tier and insertion time in a single 64-bit float, giving us strict priority ordering *and* FIFO within the same tier without any secondary sort or index scan. The multiplier `10¹²` keeps priority tiers far apart (no bleed-through from timestamp magnitude).

Alternatives considered:

- **One ZSET per priority level** (`jobs:queue:10`, `jobs:queue:9`, …): Workers would need to check 10 keys in order; logic is more complex and does not gracefully handle dynamic priority changes.
- **PostgreSQL `SELECT … FOR UPDATE SKIP LOCKED`**: Correct and simpler, but benchmarks show lock contention at > ~500 concurrent workers; chosen approach scales horizontally with Redis.

---

## 4. Retry Backoff Strategy

**Approach chosen:**
Exponential backoff with **full jitter** (AWS-style). The next attempt is scheduled using the `jobs:scheduled` ZSET so the job sleeps without holding any lock or connection.

**Formula:**
```
delay_seconds = random(0, min(base × 2^(attempt - 1), cap))
```

`attempt` is 1-indexed: the first retry is attempt 1, giving `2^0 = 1` (no doubling yet). Each subsequent attempt doubles the ceiling.

**Timing** (default `max_retries = 3`, `base = 30 s`, `cap = 3600 s`):

| attempt | max delay              | expected (avg) |
|---------|------------------------|----------------|
| 1       | 30 s  (base × 2⁰)     | ~15 s          |
| 2       | 60 s  (base × 2¹)     | ~30 s          |
| 3       | 120 s (base × 2²)     | ~60 s          |
| > 3     | — job marked FAILED permanently | —   |

Full jitter was chosen over capped exponential (no jitter) because under a mass failure event (e.g., downstream API outage) all retrying jobs would otherwise re-hit the dependency simultaneously, causing a thundering herd. Jitter spreads the load across the window.

`base = 30 s` and `cap = 3600 s` were chosen as reasonable defaults for network-dependent jobs; both will be environment-variable overrides so operators can tune per job type.

---

## 5. One Thing I Would Do Differently With More Time

**Giving the AI more creative freedom under time pressure:**
Due to time constraints, I allowed the AI more autonomy than I normally would — reviewing its output at a higher level rather than critically examining every design choice and implementation detail. In a more relaxed timeline I would have pushed back more on specific decisions, questioned trade-offs more rigorously, and iterated through alternatives before settling on an approach. The system works, but some choices were accepted on trust rather than on thorough evaluation.

**Not manually verifying the edge case tests thoroughly enough:**
The test suite covers a wide range of edge cases, but I did not manually trace through each one to confirm it was actually exercising the intended behavior rather than passing for the wrong reason. Some edge case tests may be asserting the correct outcome through an incorrect path, or may be too shallow to catch a real regression. With more time I would have stepped through the critical edge cases — particularly around concurrency, cancellation, and retry exhaustion — to make sure each test would fail if the code were broken in the specific way it is meant to guard against.
