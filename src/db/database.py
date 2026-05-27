from __future__ import annotations

from collections.abc import AsyncGenerator

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from src.core.config import get_settings


def _build_engine():
    s = get_settings()
    return create_async_engine(
        s.database_url,
        pool_pre_ping=True,   # discard stale connections before use
        pool_size=10,
        max_overflow=20,
        echo=s.debug,
    )


engine = _build_engine()

AsyncSessionLocal = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,   # keep attributes accessible after commit
)


async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """FastAPI dependency that yields a single session per request."""
    async with AsyncSessionLocal() as session:
        yield session
