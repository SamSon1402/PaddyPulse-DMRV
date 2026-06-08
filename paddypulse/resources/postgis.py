"""PostGIS resource.

We expose two engines:

- Async (asyncpg) for the FastAPI side.
- Sync (psycopg2) for Dagster assets — Dagster's resource lifecycle is
  synchronous and most asset code is happy with sync I/O.

Both point at the same database. The async one is intentionally lazy so
import-time doesn't try to open a pool when we're running ``dagster dev``.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

import sqlalchemy as sa
from dagster import ConfigurableResource
from pydantic import Field
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker


class PostGISResource(ConfigurableResource):
    """Connection resource for PostGIS.

    Used by every asset that needs to read paddy geometries or write
    intermediate results. The ``with_session`` helper hands out a
    SQLAlchemy session inside a transaction; commits on success, rolls
    back on exception.
    """

    sync_database_url: str = Field(
        ...,
        description="psycopg2-style URL, e.g. postgresql://user:pwd@host/db",
    )
    pool_size: int = 5
    statement_timeout_ms: int = 60_000

    # Engines are heavy. Build them on first use; share across asset
    # invocations within the same Dagster process.
    _engine: Engine | None = None
    _session_factory: sessionmaker[Session] | None = None

    def _ensure_engine(self) -> Engine:
        if self._engine is None:
            self._engine = sa.create_engine(
                self.sync_database_url,
                pool_size=self.pool_size,
                pool_pre_ping=True,
                connect_args={
                    "options": f"-c statement_timeout={self.statement_timeout_ms}",
                },
            )
            self._session_factory = sessionmaker(
                bind=self._engine, expire_on_commit=False
            )
        return self._engine

    @contextmanager
    def with_session(self) -> Iterator[Session]:
        """Yield a session inside a transaction.

        Example::

            with postgis.with_session() as s:
                rows = s.execute(sa.text("SELECT paddy_id FROM paddies"))
        """
        self._ensure_engine()
        assert self._session_factory is not None
        session = self._session_factory()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def fetch_paddy_geoms(self, region_key: str) -> list[dict]:
        """Return paddy boundaries as GeoJSON-ready dicts.

        Used by the SAR preprocessing asset to clip Sentinel rasters
        per-paddy. We deliberately return ``geom`` as GeoJSON text and
        not WKB; rasterio.features.geometry_mask is happiest with
        __geo_interface__-shaped objects.
        """
        sql = sa.text(
            """
            SELECT
                paddy_id,
                ST_AsGeoJSON(geom)::json AS geom,
                area_ha,
                farmer_id,
                crop_calendar_id
            FROM paddies
            WHERE region_key = :region_key
              AND active = TRUE
            ORDER BY paddy_id
            """
        )
        with self.with_session() as s:
            return [dict(r._mapping) for r in s.execute(sql, {"region_key": region_key})]
