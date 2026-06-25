"""Async database engine + session factory with boot-time retry."""
from __future__ import annotations
import asyncio
from collections.abc import AsyncGenerator
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from .config import settings
from .models import Base

engine = create_async_engine(settings.DATABASE_URL, echo=settings.SQL_ECHO, pool_pre_ping=True)
SessionLocal = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

async def get_session() -> AsyncGenerator[AsyncSession, None]:
    async with SessionLocal() as session:
        yield session

async def init_db() -> None:
    """Wait for the DB, then enable extensions + create tables.
    Retries so a cold-start race with Postgres does not kill the app."""
    last = None
    for attempt in range(1, 16):
        try:
            async with engine.begin() as conn:
                await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector;"))
                await conn.execute(text('CREATE EXTENSION IF NOT EXISTS "uuid-ossp";'))
                await conn.run_sync(Base.metadata.create_all)
            print(f"DB ready (attempt {attempt})")
            return
        except Exception as e:
            last = e
            print(f"DB not ready, retry {attempt}/15: {e}")
            await asyncio.sleep(3)
    raise RuntimeError(f"DB never came up: {last}")
