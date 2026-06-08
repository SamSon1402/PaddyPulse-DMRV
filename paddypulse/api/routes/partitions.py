"""/v1/partitions — partition health for the ops console.

Lets the FDE/CSM quickly answer "is the Mekong pipeline current?"
without opening Dagster. We read from the ``dagster_materializations``
view (defined in schema.sql) which projects Dagster's event log into
something we can SQL against.
"""

from __future__ import annotations

from datetime import date, timedelta

from fastapi import APIRouter, Depends, Query
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from paddypulse.api.deps import db_session
from paddypulse.api.schemas import PartitionState, PartitionWindow

router = APIRouter()


@router.get(
    "/{asset_key}",
    response_model=PartitionWindow,
    summary="Partition status for one asset across a date window",
)
async def get_asset_window(
    asset_key: str,
    region_key: str = Query(..., description="e.g. vnm-mekong"),
    days: int = Query(30, ge=1, le=365, description="Days back from today"),
    session: AsyncSession = Depends(db_session),
) -> PartitionWindow:
    """Status of every partition for ``asset_key`` over the last ``days`` days."""

    to_date = date.today()
    from_date = to_date - timedelta(days=days)

    sql = text(
        """
        WITH dates AS (
            SELECT generate_series(:from_date::date, :to_date::date, '1 day'::interval)::date AS d
        )
        SELECT
            :asset_key                            AS asset_key,
            :region_key                           AS region_key,
            dates.d                               AS date,
            COALESCE(m.status, 'missing')         AS status,
            m.last_updated,
            m.dagster_run_id,
            COALESCE(m.metadata, '{}'::jsonb)     AS metadata
        FROM dates
        LEFT JOIN dagster_materializations m
            ON m.asset_key  = :asset_key
           AND m.region_key = :region_key
           AND m.date       = dates.d
        ORDER BY dates.d
        """
    )

    rows = await session.execute(
        sql,
        {
            "asset_key": asset_key,
            "region_key": region_key,
            "from_date": from_date,
            "to_date": to_date,
        },
    )
    states = [PartitionState(**dict(r._mapping)) for r in rows]
    n_mat = sum(1 for s in states if s.status == "materialized")
    return PartitionWindow(
        region_key=region_key,
        asset_key=asset_key,
        from_date=from_date,
        to_date=to_date,
        states=states,
        pct_materialized=round(n_mat / len(states), 4) if states else 0.0,
    )
