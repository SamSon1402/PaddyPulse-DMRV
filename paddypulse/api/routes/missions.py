"""/v1/missions — list and inspect customer missions."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from paddypulse.api.deps import db_session
from paddypulse.api.schemas import MissionDetail, MissionSummary, MissionStatus

router = APIRouter()


# ---------------------------------------------------------------------------
# GET /v1/missions
# ---------------------------------------------------------------------------


@router.get(
    "",
    response_model=list[MissionSummary],
    summary="List all active customer missions",
)
async def list_missions(
    status_filter: MissionStatus | None = Query(default=None, alias="status"),
    registry: str | None = Query(default=None, description="Verra | Gold Standard | Article 6.2"),
    session: AsyncSession = Depends(db_session),
) -> list[MissionSummary]:
    """List missions, optionally filtered by status or registry."""

    sql = text(
        """
        SELECT
            m.mission_id,
            m.customer,
            m.region_key,
            r.label                AS region_label,
            m.registry,
            m.cycle,
            m.status,
            COUNT(p.paddy_id)::int AS paddies_count,
            m.next_issuance_date
        FROM missions m
        JOIN regions r ON r.region_key = m.region_key
        LEFT JOIN paddies p
            ON p.region_key = m.region_key AND p.active = TRUE
        WHERE m.active = TRUE
          AND (:status IS NULL OR m.status = :status)
          AND (:registry IS NULL OR m.registry = :registry)
        GROUP BY m.mission_id, r.label
        ORDER BY m.next_issuance_date NULLS LAST, m.customer
        """
    )

    rows = await session.execute(sql, {"status": status_filter, "registry": registry})
    return [MissionSummary(**dict(r._mapping)) for r in rows]


# ---------------------------------------------------------------------------
# GET /v1/missions/{mission_id}
# ---------------------------------------------------------------------------


@router.get(
    "/{mission_id}",
    response_model=MissionDetail,
    summary="Detail for one mission",
    responses={404: {"description": "Mission not found"}},
)
async def get_mission(
    mission_id: str,
    session: AsyncSession = Depends(db_session),
) -> MissionDetail:
    sql = text(
        """
        SELECT
            m.mission_id,
            m.customer,
            m.region_key,
            r.label                          AS region_label,
            m.registry,
            m.cycle,
            m.status,
            m.verra_project_id,
            m.csm_user_id,
            m.fde_user_id,
            m.requirements,
            m.next_issuance_date,
            COUNT(p.paddy_id)::int           AS paddies_count,
            li.submitted_at                  AS last_issuance_at,
            li.issued_credits_tco2e          AS last_issued_credits_tco2e
        FROM missions m
        JOIN regions r ON r.region_key = m.region_key
        LEFT JOIN paddies p
            ON p.region_key = m.region_key AND p.active = TRUE
        LEFT JOIN LATERAL (
            SELECT submitted_at, issued_credits_tco2e
            FROM issuance_bundles
            WHERE mission_id = m.mission_id
              AND submitted_at IS NOT NULL
            ORDER BY submitted_at DESC
            LIMIT 1
        ) li ON TRUE
        WHERE m.mission_id = :mission_id
        GROUP BY m.mission_id, r.label, li.submitted_at, li.issued_credits_tco2e
        """
    )

    row = (await session.execute(sql, {"mission_id": mission_id})).one_or_none()
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Mission {mission_id!r} not found",
        )
    return MissionDetail(**dict(row._mapping))
