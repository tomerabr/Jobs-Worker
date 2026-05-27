from __future__ import annotations

import uuid
from datetime import datetime
from enum import Enum

from pydantic import BaseModel, ConfigDict, Field


# ---------------------------------------------------------------------------
# Enums — mirror the PostgreSQL enum types exactly
# ---------------------------------------------------------------------------

class JobStatus(str, Enum):
    scheduled  = "scheduled"
    pending    = "pending"
    processing = "processing"
    completed  = "completed"
    failed     = "failed"
    cancelled  = "cancelled"


class LogLevel(str, Enum):
    debug   = "debug"
    info    = "info"
    warning = "warning"
    error   = "error"


# ---------------------------------------------------------------------------
# Request bodies
# ---------------------------------------------------------------------------

class JobCreate(BaseModel):
    job_type:        str            = Field(..., min_length=1, max_length=100)
    payload:         dict           = Field(default_factory=dict)
    priority:        int            = Field(default=5, ge=1, le=10)
    max_retries:     int            = Field(default=3, ge=0, le=10)
    timeout_seconds: int            = Field(default=300, ge=1, le=86400)
    scheduled_at:    datetime | None = None
    idempotency_key: str | None     = Field(default=None, max_length=255)
    metadata:        dict           = Field(default_factory=dict)


class CancelRequest(BaseModel):
    reason: str | None = Field(default=None, max_length=500)


class RetryRequest(BaseModel):
    priority_override:  int | None = Field(default=None, ge=1, le=10)
    reset_retry_count:  bool       = False


# ---------------------------------------------------------------------------
# Response shapes
# ---------------------------------------------------------------------------

class JobResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id:           uuid.UUID
    job_type:     str
    status:       JobStatus
    priority:     int
    retry_count:  int
    max_retries:  int
    progress_pct: int | None      = None
    scheduled_at: datetime | None = None
    created_at:   datetime
    updated_at:   datetime


class JobLogResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    id:         uuid.UUID
    log_level:  LogLevel
    message:    str
    # ORM attr is 'log_metadata' to avoid shadowing DeclarativeBase.metadata
    metadata:   dict | None = Field(default=None, validation_alias="log_metadata")
    worker_id:  str | None  = None
    created_at: datetime


class JobDetailResponse(JobResponse):
    """Full job record returned by GET /jobs/{job_id}."""

    model_config = ConfigDict(from_attributes=True, populate_by_name=True)

    payload:         dict           = Field(default_factory=dict)
    result:          dict | None    = None
    # ORM stores this as 'last_error'; API spec calls it 'error_message'
    error_message:   str | None     = Field(default=None, validation_alias="last_error")
    worker_id:       str | None     = None
    timeout_seconds: int            = 300
    started_at:      datetime | None = None
    completed_at:    datetime | None = None
    # ORM uses 'job_metadata' to avoid shadowing DeclarativeBase.metadata
    metadata:        dict           = Field(default_factory=dict, validation_alias="job_metadata")
    logs:            list[JobLogResponse] = Field(default_factory=list)


class JobListResponse(BaseModel):
    items:  list[JobResponse]
    total:  int
    limit:  int
    offset: int


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

class DependencyStatus(BaseModel):
    status:     str
    latency_ms: float | None = None
    error:      str | None   = None


class DependenciesStatus(BaseModel):
    postgres: DependencyStatus
    redis:    DependencyStatus


class QueueStats(BaseModel):
    pending:    int
    processing: int
    scheduled:  int
    failed:     int


class HealthResponse(BaseModel):
    status:       str               # healthy | degraded | unhealthy
    timestamp:    datetime
    version:      str
    dependencies: DependenciesStatus
    queue_stats:  QueueStats


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------

class ErrorResponse(BaseModel):
    error:   str
    message: str
    details: dict | None = None
