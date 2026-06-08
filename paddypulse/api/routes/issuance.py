"""/v1/issuance — preview the credits a mission will issue this cycle.

CSMs use this to give customers a heads-up before the month-end Verra
submission. Reads from the ``issuance_bundles`` table written by the
``verra_issuance_pkg`` asset (well, by an IO manager that Dagster fires
on materialization).
"""

from __future__ import annotations

from datetime import date

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from paddypulse.api.deps import db_session
from paddypulse.api.schemas import IssuancePreview

router = APIRouter()


@router.get(
    "/{mission_id}/preview",
    response_model=IssuancePreview,
    summary="Preview the issuance for the current open cycle",
    responses={404: {"description": "No open cycle for this mission"}},
)
async def preview_issuance(
    mission_id: str,
    session: AsyncSession = Depends(db_session),
) -> IssuancePreview:
    sql = text(
        """
        SELECT
            ib.mission_id,
            m.region_key,
            ib.cycle_start,
            ib.cycle_end,
            ib.baseline_tco2e,
            ib.project_tco2e,
            ib.leakage_tco2e,
            ib.buffer_pool_tco2e,
            ib.issued_credits_tco2e,
            ib.bundle_uri,
            ib.bundle_sha256,
            ib.submitted_at AS submitted_to_verra_at
        FROM issuance_bundles ib
        JOIN missions m ON m.mission_id = ib.mission_id
        WHERE ib.mission_id = :mission_id
          AND ib.submitted_at IS NULL    -- only the open cycle
        ORDER BY ib.cycle_end DESC
        LIMIT 1
        """
    )
    row = (await session.execute(sql, {"mission_id": mission_id})).one_or_none()
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"No open issuance cycle for mission {mission_id!r}",
        )
    return IssuancePreview(**dict(row._mapping))


@router.get(
    "/{mission_id}/history",
    response_model=list[IssuancePreview],
    summary="Past submitted issuances for a mission",
)
async def issuance_history(
    mission_id: str,
    session: AsyncSession = Depends(db_session),
) -> list[IssuancePreview]:
    sql = text(
        """
        SELECT
            ib.mission_id,
            m.region_key,
            ib.cycle_start,
            ib.cycle_end,
            ib.baseline_tco2e,
            ib.project_tco2e,
            ib.leakage_tco2e,
            ib.buffer_pool_tco2e,
            ib.issued_credits_tco2e,
            ib.bundle_uri,
            ib.bundle_sha256,
            ib.submitted_at AS submitted_to_verra_at
        FROM issuance_bundles ib
        JOIN missions m ON m.mission_id = ib.mission_id
        WHERE ib.mission_id = :mission_id
          AND ib.submitted_at IS NOT NULL
        ORDER BY ib.submitted_at DESC
        LIMIT 24
        """
    )
    rows = await session.execute(sql, {"mission_id": mission_id})
    return [IssuancePreview(**dict(r._mapping)) for r in rows]
