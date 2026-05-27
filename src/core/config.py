from __future__ import annotations

from functools import lru_cache

from pydantic import computed_field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Central configuration loaded from environment variables (and optionally
    a .env file).  All values can be overridden at runtime — docker-compose
    injects them via the `environment:` block of each service.

    Call `get_settings()` everywhere instead of instantiating this class
    directly; the lru_cache makes it a de-facto singleton so the .env file
    is only read once per process.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,   # DATABASE_URL == database_url
        extra="ignore",         # don't raise on unrecognised env vars
    )

    # ------------------------------------------------------------------
    # PostgreSQL
    # asyncpg dialect is used at runtime (SQLAlchemy async engine).
    # psycopg2 dialect is derived below for Alembic (sync migrations).
    # ------------------------------------------------------------------
    database_url: str = (
        "postgresql+asyncpg://jobqueue:dev@localhost:5432/jobqueue"
    )

    @computed_field  # type: ignore[misc]
    @property
    def sync_database_url(self) -> str:
        """Synchronous URL for Alembic — swaps asyncpg driver for psycopg2."""
        return self.database_url.replace(
            "postgresql+asyncpg://", "postgresql+psycopg2://"
        )

    # ------------------------------------------------------------------
    # Redis
    # ------------------------------------------------------------------
    redis_url: str = "redis://localhost:6379/0"

    # ------------------------------------------------------------------
    # API
    # ------------------------------------------------------------------
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    debug: bool = False
    log_level: str = "info"

    # ------------------------------------------------------------------
    # Idempotency
    # How long the Redis deduplication key is retained after job submission.
    # ------------------------------------------------------------------
    idempotency_ttl_seconds: int = 86_400  # 24 hours

    # ------------------------------------------------------------------
    # Worker — concurrency and timing
    # ------------------------------------------------------------------
    worker_concurrency: int = 4

    # Interval between each heartbeat write (Redis + Postgres).
    heartbeat_interval_seconds: int = 15

    # TTL on the Redis heartbeat key.  Must be > heartbeat_interval_seconds
    # to tolerate at least one missed beat before the key expires.
    # Rule of thumb: heartbeat_interval_seconds * 3.
    heartbeat_ttl_seconds: int = 45

    # How often the reaper scans Postgres for stale `processing` jobs.
    reaper_interval_seconds: int = 30

    # How often the scheduler promotes due `scheduled` jobs to `pending`.
    scheduler_interval_seconds: int = 1

    # Redis lock TTL in milliseconds.  Should be >= the longest expected
    # job execution time so the lock doesn't expire mid-execution.
    job_lock_ttl_ms: int = 600_000  # 10 minutes

    # ------------------------------------------------------------------
    # Retry policy — exponential backoff with full jitter
    # delay = random(0, min(base * 2^(attempt-1), cap))
    # ------------------------------------------------------------------
    retry_base_seconds: int = 30
    retry_cap_seconds: int = 3_600   # 1 hour

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------
    @field_validator("heartbeat_ttl_seconds")
    @classmethod
    def ttl_exceeds_interval(cls, ttl: int, info: object) -> int:
        # Access sibling field via info.data (available in pydantic v2)
        data = getattr(info, "data", {})
        interval = data.get("heartbeat_interval_seconds", 15)
        if ttl <= interval:
            raise ValueError(
                f"heartbeat_ttl_seconds ({ttl}) must be greater than "
                f"heartbeat_interval_seconds ({interval})"
            )
        return ttl

    @field_validator("log_level")
    @classmethod
    def normalise_log_level(cls, v: str) -> str:
        level = v.upper()
        valid = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        if level not in valid:
            raise ValueError(f"log_level must be one of {valid}, got '{v}'")
        return v.lower()  # uvicorn expects lowercase


@lru_cache
def get_settings() -> Settings:
    """
    Return the application settings singleton.

    Usage:
        from src.core.config import get_settings
        settings = get_settings()

    In tests, call `get_settings.cache_clear()` before overriding env vars
    to force a fresh Settings instance.
    """
    return Settings()
