"""
Async PostgreSQL connection pool using asyncpg + SQLAlchemy async engine.
"""
from __future__ import annotations

from typing import Optional

import asyncpg
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker, create_async_engine

from src.config import settings
from src.models import Base

_engine: Optional[AsyncEngine] = None
_session_factory: Optional[async_sessionmaker] = None


async def init_db(database_url: Optional[str] = None) -> None:
    """
    Initialize the async engine, create all tables (idempotent).
    Call once at application startup.
    """
    global _engine, _session_factory

    url = database_url or settings.database_url
    _engine = create_async_engine(
        url,
        pool_size=10,
        max_overflow=20,
        pool_pre_ping=True,
        echo=False,
    )
    _session_factory = async_sessionmaker(_engine, expire_on_commit=False)

    async with _engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)


async def close_db() -> None:
    """Dispose the engine — call at shutdown."""
    global _engine
    if _engine:
        await _engine.dispose()
        _engine = None


def get_session() -> AsyncSession:
    """Return a new AsyncSession from the pool."""
    if _session_factory is None:
        raise RuntimeError("Database not initialised — call init_db() first.")
    return _session_factory()


async def get_raw_connection() -> asyncpg.Connection:
    """
    Return a raw asyncpg connection (for upserts that need fine-grained control).
    Caller is responsible for releasing it.
    """
    if _engine is None:
        raise RuntimeError("Database not initialised — call init_db() first.")
    # Extract asyncpg DSN from SQLAlchemy URL
    dsn = str(_engine.url).replace("postgresql+asyncpg", "postgresql")
    return await asyncpg.connect(dsn)
