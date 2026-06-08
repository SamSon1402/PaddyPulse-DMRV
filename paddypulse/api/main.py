"""FastAPI application.

Exposes the data Dagster produces to:

- The CarbonFarm internal ops UI (mission status, partition health).
- CSM tooling that needs read-only access to per-customer issuance.
- A future Superset dashboard via the read-replica.

We keep the API a separate process from Dagster on purpose:

- API uptime is decoupled from the orchestrator's release cycle.
- We don't want a Dagster restart (frequent) to disrupt customer
  dashboards (must stay up).
- The API only reads from PostGIS; Dagster is the only writer.

Run::

    uvicorn paddypulse.api.main:app --reload --port 8080
"""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator

import structlog
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine

from paddypulse import __version__
from paddypulse.api.routes import issuance, missions, partitions
from paddypulse.api.settings import Settings

log = structlog.get_logger()


# ---------------------------------------------------------------------------
# App lifecycle
# ---------------------------------------------------------------------------


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Create + dispose the async DB engine on startup/shutdown."""
    settings = Settings()
    engine: AsyncEngine = create_async_engine(
        settings.database_url,
        pool_size=10,
        max_overflow=5,
        pool_pre_ping=True,
    )
    app.state.engine = engine
    app.state.session_factory = async_sessionmaker(engine, expire_on_commit=False)
    log.info("api.startup", database=str(engine.url).replace(":", "***", 2))
    try:
        yield
    finally:
        await engine.dispose()
        log.info("api.shutdown")


# ---------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------

app = FastAPI(
    title="PaddyPulse-DMRV API",
    version=__version__,
    description=(
        "Read-only API over the PaddyPulse-DMRV PostGIS database. Used by "
        "CSM tooling, the internal ops console, and (eventually) Superset."
    ),
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://carbonfarm.local", "http://localhost:3000"],
    allow_credentials=True,
    allow_methods=["GET"],
    allow_headers=["*"],
)

# Routers
app.include_router(missions.router,    prefix="/v1/missions",    tags=["missions"])
app.include_router(partitions.router,  prefix="/v1/partitions",  tags=["partitions"])
app.include_router(issuance.router,    prefix="/v1/issuance",    tags=["issuance"])


@app.get("/health", tags=["meta"])
async def health() -> dict[str, str]:
    return {"status": "ok", "version": __version__}
