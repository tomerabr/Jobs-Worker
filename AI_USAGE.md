# AI Tool Usage

---

## Tools I Used

- Claude (Anthropic) — claude-sonnet-4-6
- Gemini (Google) — Advanced Model

---

## What Helped Most

1. Redis score formula for composite priority + FIFO:
    The AI understood that the redis queue score is a merged formula of priority and timestamp and knew how to make this formula immidietly. 

2. Testing:
    The AI helped me resolve Docker permissions issues, think of edge cases for testing, fix the code after tests have failed.

---

## What I Had to Fix

1. Heartbeat TTL / reaper interval relationship:
    The AI suggested that the TTL and the heartbeat's interval both be 15s. That caused that at the same time the heartbeat is gone and the reaper to move the job to another worker, because there is no heartbeat. But the worker is still running, it just delayed => there are 2 workers that procces the same job. 
    So I had to fix the TTL to be 45s, so only after 3 times that there is no heartbeat the worker will be considered dead.

2. ROLLBACK spam:
    Every `async with AsyncSessionLocal() as session:` block that exits without an explicit `await session.commit()` causes SQLAlchemy to call `ROLLBACK` on the open transaction, which appears as noisy `ROLLBACK` entries in the Postgres logs. The generated code had early `return` statements inside session blocks (e.g., `if rowcount == 0: return`) that triggered this on every no-op reaper tick. The correct pattern is to always call `commit()` unconditionally at the end of the block — including for zero-row UPDATE results — and move any early-exit logic to *after* the session closes.


---

## What AI Struggled With

1. Testing
    It took time to the AI to understand what are the problems with the code when running some of its tests. Sometimes some fixes made bugs for other tests. Only after I asked it to print stack strace and logs for each test, and I told it the problem for each failed test the AI fixed the tests.
