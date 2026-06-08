"""Shared FastAPI dependencies."""

from __future__ import annotations

from typing import AsyncIterator

from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncSession


async def db_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Yield an async DB session bound to the per-request lifetime."""
    factory = request.app.state.session_factory
    async with factory() as session:
        yield session
