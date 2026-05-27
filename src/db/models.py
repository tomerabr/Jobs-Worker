from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    Integer,
    SmallInteger,
    String,
    Text,
    TIMESTAMP,
)
from sqlalchemy.dialects.postgresql import ENUM, JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


# Reference the PostgreSQL enum types created by schema.sql.
# create_type=False prevents SQLAlchemy from issuing a redundant CREATE TYPE.
_job_status = ENUM(
    "scheduled", "pending", "processing", "completed", "failed", "cancelled",
    name="job_status",
    create_type=False,
)

_log_level = ENUM(
    "debug", "info", "warning", "error",
    name="log_level",
    create_type=False,
)


class Job(Base):
    __tablename__ = "jobs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_type: Mapped[str] = mapped_column(String(100), nullable=False)

    status: Mapped[str] = mapped_column(_job_status, nullable=False, default="pending")
    priority: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=5)

    payload: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    result: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)

    progress_pct: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)

    retry_count: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=0)
    max_retries: Mapped[int] = mapped_column(SmallInteger, nullable=False, default=3)

    worker_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    worker_heartbeat_at: Mapped[datetime | None] = mapped_column(
        TIMESTAMP(timezone=True), nullable=True
    )

    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False, default=300)
    scheduled_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    enqueued_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(TIMESTAMP(timezone=True), nullable=True)

    idempotency_key: Mapped[str | None] = mapped_column(
        String(255), nullable=True, unique=True
    )

    # 'metadata' is reserved on DeclarativeBase (it's the MetaData object).
    # Map the Python attribute 'job_metadata' to the SQL column 'metadata'.
    # Pydantic schemas expose this as 'metadata' via validation_alias.
    job_metadata: Mapped[dict] = mapped_column("metadata", JSONB, nullable=False, default=dict)

    created_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), nullable=False, server_default="NOW()"
    )
    updated_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), nullable=False, server_default="NOW()"
    )

    logs: Mapped[list[JobLog]] = relationship(
        "JobLog", back_populates="job", cascade="all, delete-orphan"
    )
    job_result: Mapped[JobResult | None] = relationship(
        "JobResult", back_populates="job", cascade="all, delete-orphan", uselist=False
    )

    __table_args__ = (
        CheckConstraint("priority BETWEEN 1 AND 10", name="chk_jobs_priority"),
        CheckConstraint("progress_pct BETWEEN 0 AND 100", name="chk_jobs_progress_pct"),
        CheckConstraint("max_retries >= 0", name="chk_jobs_max_retries"),
        CheckConstraint("timeout_seconds > 0", name="chk_jobs_timeout"),
    )


class JobLog(Base):
    __tablename__ = "job_logs"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False
    )
    log_level: Mapped[str] = mapped_column(_log_level, nullable=False, default="info")
    # The job status this log entry records a transition to.
    # NULL for informational logs (heartbeat, progress) that are not transitions.
    status: Mapped[str | None] = mapped_column(_job_status, nullable=True)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    # 'metadata' is reserved on DeclarativeBase; map Python attr to SQL column 'metadata'.
    log_metadata: Mapped[dict | None] = mapped_column("metadata", JSONB, nullable=True)
    worker_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), nullable=False, server_default="NOW()"
    )

    job: Mapped[Job] = relationship("Job", back_populates="logs")


class JobResult(Base):
    __tablename__ = "job_results"

    id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    job_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True),
        ForeignKey("jobs.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    output: Mapped[dict] = mapped_column(JSONB, nullable=False, default=dict)
    output_size_bytes: Mapped[int | None] = mapped_column(Integer, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        TIMESTAMP(timezone=True), nullable=False, server_default="NOW()"
    )

    job: Mapped[Job] = relationship("Job", back_populates="job_result")
