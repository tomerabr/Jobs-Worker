"""
Shared pytest fixtures and result-logging hook.

Every test emits one log line to the "test_results" logger:
  ✓ PASSED   <node_id>
  ✗ FAILED   <node_id> — <reason>
  ✗ ERROR    <node_id> — <reason>    (setup / teardown errors)
  - SKIPPED  <node_id> — <reason>

Run with -s or --log-cli-level=INFO to see these lines in real time.
They also appear in the captured log section of -v output.


Isolation strategy
──────────────────
• Postgres  — points at a dedicated `jobqueue_test` database on the same
              Docker/local container.  ENUM types + tables are created once
              per session; all rows are truncated between tests.
• Redis     — the module-level `src.core.redis` singleton is replaced with
              a fresh `fakeredis.aioredis.FakeRedis` per test.  The three
              Lua scripts are replaced with equivalent Python coroutines so
              the `lupa` C-extension is not required on any platform.

Docker note
───────────
When running inside the `api` container via `docker compose run`, the
container's DATABASE_URL environment variable already points at the
production database.  Pass TEST_DATABASE_URL to redirect pytest to the
test database without touching the production one:

    docker compose run --rm \\
        -e TEST_DATABASE_URL="postgresql+asyncpg://jobqueue:<pw>@postgres:5432/jobqueue_test" \\
        api pytest -v
"""
from __future__ import annotations

import os

# ── Forcefully redirect DATABASE_URL to the test database BEFORE any
# application module is imported.  src.db.database builds the SQLAlchemy
# engine at import time from get_settings().database_url, so this override
# must land first.
#
# Priority order:
#   1. TEST_DATABASE_URL  (explicit override, e.g. from Docker Compose run)
#   2. DATABASE_URL with the db name swapped to jobqueue_test
#   3. Hard-coded localhost default for bare-metal dev
_test_db_url = os.environ.get("TEST_DATABASE_URL")
if not _test_db_url:
    _existing = os.environ.get("DATABASE_URL", "")
    if _existing and "/jobqueue" in _existing:
        # Swap the db name so we never accidentally write to the production db.
        _test_db_url = _existing.rsplit("/jobqueue", 1)[0] + "/jobqueue_test"
    else:
        _test_db_url = "postgresql+asyncpg://jobqueue:dev@localhost:5432/jobqueue_test"

os.environ["DATABASE_URL"] = _test_db_url

import asyncio
import time
import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

# Clear the lru_cache so that get_settings() re-reads the overridden env var.
from src.core.config import get_settings
get_settings.cache_clear()

# Now safe to import the application stack.
from src.api.main import app
from src.db.database import get_db
from src.db.models import Base, Job
import src.core.redis as rdb

# ──────────────────────────────────────────────────────────────────────────────
# Test-database engine + session factory  (NullPool — no cross-test reuse)
#
# asyncpg binds every connection to the event loop that created it.
# pytest-asyncio gives each test its own function-scoped event loop, so a
# pooled connection from test N is bound to a loop that is already closed by
# the time test N+1 runs.  The result is the cascade of errors:
#
#   "Future attached to a different loop"
#   "Event loop is closed"
#
# NullPool fixes this at the root: every `async with session:` block opens a
# brand-new connection and closes it on exit.  Nothing is ever pooled, so
# there are no stale cross-loop connections to reuse.
#
# Three modules import AsyncSessionLocal directly at import time; we must patch
# all of them after importing so they all share the same NullPool factory.
# ──────────────────────────────────────────────────────────────────────────────

from sqlalchemy.pool import NullPool
import src.db.database as _db_mod
import src.worker.processor as _proc_mod
import src.worker.tasks as _tasks_mod
import src.api.main as _main_mod

_settings = get_settings()

_test_engine = create_async_engine(
    _settings.database_url, echo=False, poolclass=NullPool
)
_TestSessionLocal = async_sessionmaker(
    _test_engine, class_=AsyncSession, expire_on_commit=False
)

# Patch every module that captured AsyncSessionLocal or engine by direct import.
# src.api.main imports both `engine` (used in lifespan dispose) and
# `AsyncSessionLocal` (used directly in the health endpoint — not through get_db,
# so the dependency override alone is insufficient).
_db_mod.engine = _test_engine
_db_mod.AsyncSessionLocal = _TestSessionLocal
_proc_mod.AsyncSessionLocal = _TestSessionLocal
_tasks_mod.AsyncSessionLocal = _TestSessionLocal
_main_mod.engine = _test_engine
_main_mod.AsyncSessionLocal = _TestSessionLocal


# ──────────────────────────────────────────────────────────────────────────────
# Session-scoped: create ENUM types + tables once for the whole test run
# ──────────────────────────────────────────────────────────────────────────────

@pytest_asyncio.fixture(scope="session", autouse=True)
async def setup_schema():
    """Drop and recreate all ORM tables + enum types in the test database.

    drop_all + create_all (instead of just create_all) guarantees that column
    renames and additions are always reflected.  ENUM types are created
    separately because SQLAlchemy's drop_all does not drop custom types.
    """
    async with _test_engine.begin() as conn:
        # Drop tables first (in FK-safe reverse order).
        await conn.run_sync(Base.metadata.drop_all)
        # CREATE TYPE … IF NOT EXISTS — types survive table drops.
        await conn.execute(text("""
            DO $$ BEGIN
                CREATE TYPE job_status AS ENUM (
                    'scheduled','pending','processing',
                    'completed','failed','cancelled'
                );
            EXCEPTION WHEN duplicate_object THEN NULL;
            END $$;
        """))
        await conn.execute(text("""
            DO $$ BEGIN
                CREATE TYPE log_level AS ENUM (
                    'debug','info','warning','error'
                );
            EXCEPTION WHEN duplicate_object THEN NULL;
            END $$;
        """))
        await conn.run_sync(Base.metadata.create_all)
    yield
    await _test_engine.dispose()


# ──────────────────────────────────────────────────────────────────────────────
# Function-scoped: truncate all rows between tests
# ──────────────────────────────────────────────────────────────────────────────

@pytest_asyncio.fixture(autouse=True)
async def clean_tables():
    """Wipe all data rows after every test so tests are fully isolated."""
    yield
    async with _test_engine.begin() as conn:
        await conn.execute(
            text("TRUNCATE job_results, job_logs, jobs CASCADE")
        )


# ──────────────────────────────────────────────────────────────────────────────
# Function-scoped: fake Redis (autouse — every test gets a fresh instance)
# ──────────────────────────────────────────────────────────────────────────────

# Python-native reimplementations of the three Lua scripts.
# These replace register_script() so the `lupa` C-extension is not required.

def _make_lua_mocks(fake):
    """Return (pickup, release, promote) coroutine callables backed by `fake`."""

    async def _pickup(keys=None, args=None):
        """Atomic: ZPOPMIN jobs:queue → SET NX jobs:lock:{id}."""
        entries = await fake.zpopmin(keys[0], 1)   # [(job_id, score)] or []
        if not entries:
            return None
        job_id, score = entries[0]
        ok = await fake.set(
            f"jobs:lock:{job_id}", args[0], nx=True, px=int(args[1])
        )
        if not ok:
            await fake.zadd(keys[0], {job_id: score})
            return [None, "LOCKED"]
        return [job_id, "OK"]

    async def _release(keys=None, args=None):
        """DEL jobs:lock:{id} only if caller still owns it."""
        owner = await fake.get(keys[0])
        if owner == args[0]:
            await fake.delete(keys[0])
            return 1
        return 0

    async def _promote(keys=None, args=None):
        """Atomic: ZREM jobs:scheduled + ZADD jobs:queue."""
        removed = await fake.zrem(keys[0], args[0])
        if not removed:
            return 0
        await fake.zadd(keys[1], {args[0]: float(args[1])})
        return 1

    return _pickup, _release, _promote


@pytest_asyncio.fixture(autouse=True)
async def fake_redis():
    """
    Replace the module-level Redis singleton in src.core.redis with an
    isolated fakeredis instance.  Yielded value is the fake client itself,
    so tests can inspect Redis state directly.
    """
    import fakeredis.aioredis as _fake_aio

    server = _fake_aio.FakeServer()
    fake = _fake_aio.FakeRedis(server=server, decode_responses=True)

    pickup, release, promote = _make_lua_mocks(fake)

    # Inject into module globals.
    rdb._pool = None
    rdb._client = fake
    rdb._pickup_script = pickup
    rdb._release_script = release
    rdb._promote_script = promote

    yield fake

    await fake.aclose()
    rdb._client = None
    rdb._pool = None
    rdb._pickup_script = None
    rdb._release_script = None
    rdb._promote_script = None


# ──────────────────────────────────────────────────────────────────────────────
# FastAPI dependency override — inject test sessions into every request
# ──────────────────────────────────────────────────────────────────────────────

async def _override_get_db():
    async with _TestSessionLocal() as session:
        yield session

app.dependency_overrides[get_db] = _override_get_db


# ──────────────────────────────────────────────────────────────────────────────
# Public fixtures
# ──────────────────────────────────────────────────────────────────────────────

@pytest_asyncio.fixture
async def client():
    """Async HTTP client wired directly to the FastAPI ASGI app."""
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
    ) as ac:
        yield ac


@pytest_asyncio.fixture
async def db():
    """Raw async session for direct database reads/writes in tests."""
    async with _TestSessionLocal() as session:
        yield session


@pytest_asyncio.fixture
async def enqueue_job(db):
    """
    Factory fixture: creates a pending Job row in Postgres and enqueues it
    in fakeredis.  Returns a coroutine the test calls like:

        job = await enqueue_job(job_type="email", priority=7)

    Any extra kwargs are forwarded to the Job constructor, so you can pass
    timeout_seconds=1, max_retries=0, etc.
    """
    async def _factory(
        job_type: str = "test_fast",
        priority: int = 5,
        payload: dict | None = None,
        max_retries: int = 3,
        **kwargs,
    ) -> Job:
        job = Job(
            job_type=job_type,
            status="pending",
            priority=priority,
            payload=payload or {},
            max_retries=max_retries,
            enqueued_at=datetime.now(timezone.utc),
            **kwargs,
        )
        db.add(job)
        await db.commit()
        await db.refresh(job)
        await rdb.enqueue_job(str(job.id), priority, int(time.time() * 1000))
        return job

    return _factory


# ──────────────────────────────────────────────────────────────────────────────
# Per-test result logging
# ──────────────────────────────────────────────────────────────────────────────

import logging as _logging

_rlog = _logging.getLogger("test_results")


def pytest_runtest_logreport(report):
    """
    Called by pytest after each phase (setup / call / teardown).

    We only care about:
      - call phase  → the test body result (PASSED / FAILED)
      - setup phase → ERROR means the test couldn't even start
      - teardown    → ERROR means cleanup blew up (rare but worth knowing)

    A clean teardown is silent to avoid log noise.
    """
    node = report.nodeid

    if report.when == "call":
        if report.passed:
            _rlog.info("PASSED   %s", node)
        elif report.failed:
            reason = _extract_reason(report)
            _rlog.error("FAILED   %s\n         %s", node, reason)
        elif report.skipped:
            reason = _extract_reason(report)
            _rlog.warning("SKIPPED  %s — %s", node, reason)

    elif report.when == "setup" and report.failed:
        reason = _extract_reason(report)
        _rlog.error("ERROR (setup)     %s\n         %s", node, reason)

    elif report.when == "teardown" and report.failed:
        reason = _extract_reason(report)
        _rlog.error("ERROR (teardown)  %s\n         %s", node, reason)


def _extract_reason(report) -> str:
    """
    Pull the most useful single-line summary out of a TestReport.

    Priority:
      1. report.longreprtext  — full traceback as plain text (best for errors)
      2. report.longrepr      — may be a ReprExceptionInfo or tuple
      3. repr(report.longrepr) — last resort
    """
    lr = report.longrepr

    if lr is None:
        return "(no detail)"

    # Skipped: longrepr is ("file", lineno, "Skipped: reason")
    if isinstance(lr, tuple) and len(lr) == 3:
        return str(lr[2])

    # ReprExceptionInfo / ExceptionChainRepr — use the last traceback entry
    # and the exception line, which together fit on two lines.
    if hasattr(lr, "reprcrash"):
        crash = lr.reprcrash
        return f"{crash.path}:{crash.lineno}: {crash.message}"

    # Plain-string long repr (e.g. from assertion rewriting)
    text = getattr(lr, "longreprtext", None) or str(lr)
    # Return only the last non-empty line — usually the AssertionError line.
    lines = [l for l in text.splitlines() if l.strip()]
    return lines[-1] if lines else text
