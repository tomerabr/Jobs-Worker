from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import socket
from contextlib import suppress
from datetime import datetime, timezone
from pathlib import Path

from src.core import redis as rdb
from src.core.config import get_settings
from src.db.database import engine
from src.worker.processor import JobProcessor
from src.worker.tasks import run_heartbeat, run_reaper, run_scheduler

HEARTBEAT_FILE = Path("/tmp/worker.heartbeat")
_POLL_BACKOFF = 0.5   # seconds to wait between polls when queue is empty


# =============================================================================
# Structured JSON logging
# =============================================================================

class _JsonFormatter(logging.Formatter):
    """Emits one JSON object per log line; includes job context when present."""

    def format(self, record: logging.LogRecord) -> str:
        entry: dict = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level":     record.levelname.lower(),
            "logger":    record.name,
            "message":   record.getMessage(),
        }
        for field in ("job_id", "job_type", "worker_id"):
            val = record.__dict__.get(field)
            if val is not None:
                entry[field] = val
        if record.exc_info:
            entry["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def _setup_logging(level: str) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(_JsonFormatter())
    logging.basicConfig(level=level.upper(), handlers=[handler], force=True)


# =============================================================================
# Worker identity
# =============================================================================

def _make_worker_id() -> str:
    """Combines hostname and PID so each replica is uniquely identifiable."""
    return f"{socket.gethostname()}-{os.getpid()}"


# =============================================================================
# Polling loop
# =============================================================================

async def _poll_loop(
    processor: JobProcessor,
    shutdown: asyncio.Event,
) -> None:
    """
    Continuously dequeues and processes jobs until the shutdown event fires.

    Back-off strategy:
      - Job found:     poll immediately again (saturate the queue)
      - Queue empty:   sleep _POLL_BACKOFF seconds, but wake early on shutdown
    """
    log = logging.getLogger("worker.loop")
    while not shutdown.is_set():
        try:
            found = await processor.poll_once()
            HEARTBEAT_FILE.touch()
            if not found:
                # Interruptible sleep — exits early when shutdown is signalled.
                with suppress(TimeoutError):
                    await asyncio.wait_for(shutdown.wait(), timeout=_POLL_BACKOFF)
        except Exception:
            log.exception(
                "unhandled error in poll loop",
                extra={"worker_id": processor.worker_id},
            )
            with suppress(TimeoutError):
                await asyncio.wait_for(shutdown.wait(), timeout=_POLL_BACKOFF)


# =============================================================================
# Entry point
# =============================================================================

async def main() -> None:
    settings = get_settings()
    _setup_logging(settings.log_level)
    log = logging.getLogger("worker.main")

    worker_id = _make_worker_id()
    log.info("worker starting", extra={"worker_id": worker_id})

    # Validate connectivity — fail fast before spawning tasks.
    await rdb.get_redis().ping()
    log.info("Redis connection OK", extra={"worker_id": worker_id})

    # Graceful-shutdown event: set by SIGTERM or SIGINT.
    shutdown = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, shutdown.set)
        except (NotImplementedError, OSError):
            # Windows does not support add_signal_handler for all signals.
            signal.signal(sig, lambda *_: shutdown.set())

    processor = JobProcessor(worker_id)

    # Spawn worker_concurrency concurrent polling loops.
    poll_tasks = [
        asyncio.create_task(_poll_loop(processor, shutdown))
        for _ in range(settings.worker_concurrency)
    ]

    # Spawn exactly one instance of each background task per worker process.
    # These are process-level, not per-concurrency-slot.
    background_tasks = [
        asyncio.create_task(run_heartbeat(worker_id, shutdown)),
        asyncio.create_task(run_reaper(worker_id, shutdown)),
        asyncio.create_task(run_scheduler(worker_id, shutdown)),
    ]

    log.info(
        "worker ready (concurrency=%d background_tasks=3: heartbeat reaper scheduler)",
        settings.worker_concurrency,
        extra={"worker_id": worker_id},
    )

    # Block until a shutdown signal arrives.
    await shutdown.wait()
    log.info(
        "shutdown signal received; waiting for in-flight jobs to finish",
        extra={"worker_id": worker_id},
    )

    # Poll loops check shutdown.is_set() at the top of every iteration and
    # finish any currently-executing handler before exiting (no task.cancel()).
    # Background tasks also respect the shutdown event and stop cleanly.
    await asyncio.gather(*poll_tasks, *background_tasks, return_exceptions=True)

    await rdb.close()
    await engine.dispose()
    log.info("worker stopped cleanly", extra={"worker_id": worker_id})


if __name__ == "__main__":
    asyncio.run(main())
