# =============================================================================
# Stage 1 — builder
# Installs all Python packages into /install so the runtime stage stays lean.
# =============================================================================
FROM python:3.11-slim AS builder

WORKDIR /build

# gcc   — needed by hiredis (C extension bundled in redis[hiredis])
# libpq-dev — needed if psycopg2 is compiled from source (psycopg2-binary
#             ships its own libpq, so this is a belt-and-suspenders safeguard)
RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      build-essential \
      libpq-dev \
 && rm -rf /var/lib/apt/lists/*

# Copy requirements first — Docker layer-cache means this only reruns on
# requirements changes, not on every source-code change.
COPY requirements.txt .

RUN pip install --no-cache-dir --prefix=/install -r requirements.txt

# =============================================================================
# Stage 2 — runtime
# Minimal image: no build tools, non-root user.
# Both the `api` and `worker` services use this image; the command is
# overridden per-service in docker-compose.yml.
# =============================================================================
FROM python:3.11-slim AS runtime

# procps provides `pgrep` / `ps` — used by the worker liveness health check.
RUN apt-get update \
 && apt-get install -y --no-install-recommends procps \
 && rm -rf /var/lib/apt/lists/*

# Dedicated non-root user — never run application code as root.
RUN groupadd --system appgroup \
 && useradd --system --gid appgroup --no-create-home appuser

WORKDIR /app

# Pull pre-built packages from the builder stage.
COPY --from=builder /install /usr/local

# Copy application source with correct ownership.
COPY --chown=appuser:appgroup src/ ./src/

USER appuser

# PYTHONDONTWRITEBYTECODE — skip .pyc files (container is ephemeral)
# PYTHONUNBUFFERED        — flush stdout/stderr immediately (visible in docker logs)
# PYTHONPATH              — make `src.*` imports resolve from /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

EXPOSE 8000

# =============================================================================
# Stage 3 — test
# Extends runtime with dev dependencies and the test suite.
# Used only by `docker compose run test pytest …`; never deployed.
# =============================================================================
FROM runtime AS test

USER root

COPY requirements-dev.txt .
RUN pip install --no-cache-dir -r requirements-dev.txt

# Give appuser write access to /app so coverage can create .coverage files.
RUN chown appuser:appgroup /app

COPY --chown=appuser:appgroup tests/ ./tests/
COPY --chown=appuser:appgroup pytest.ini .

USER appuser
