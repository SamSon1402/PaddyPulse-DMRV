"""Pydantic response schemas.

Kept in one file because they're small. If this grows past ~15 schemas
split into ``schemas/`` package.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Literal

from pydantic import BaseModel, Field


# ---------------------------------------------------------------------------
# Missions
# ---------------------------------------------------------------------------


MissionStatus = Literal["on-track", "at-risk", "blocked", "onboarding"]


class MissionSummary(BaseModel):
    mission_id: str
    customer: str
    region_key: str
    region_label: str
    registry: str = Field(..., description="Verra | Gold Standard | Article 6.2")
    cycle: Literal["monthly", "bi-monthly", "quarterly", "annual", "onboarding"]
    status: MissionStatus
    paddies_count: int
    next_issuance_date: date | None


class MissionDetail(MissionSummary):
    verra_project_id: str | None
    csm_user_id: str | None
    fde_user_id: str | None
    requirements: str
    last_issuance_at: datetime | None
    last_issued_credits_tco2e: float | None


# ---------------------------------------------------------------------------
# Partitions
# ---------------------------------------------------------------------------


PartitionStatus = Literal["materialized", "running", "failed", "missing"]


class PartitionState(BaseModel):
    asset_key: str
    region_key: str
    date: date
    status: PartitionStatus
    last_updated: datetime | None
    dagster_run_id: str | None
    metadata: dict[str, object] = Field(default_factory=dict)


class PartitionWindow(BaseModel):
    region_key: str
    asset_key: str
    from_date: date
    to_date: date
    states: list[PartitionState]
    pct_materialized: float


# ---------------------------------------------------------------------------
# Issuance
# ---------------------------------------------------------------------------


class IssuancePreview(BaseModel):
    mission_id: str
    region_key: str
    cycle_start: date
    cycle_end: date
    baseline_tco2e: float
    project_tco2e: float
    leakage_tco2e: float
    buffer_pool_tco2e: float
    issued_credits_tco2e: float
    bundle_uri: str | None
    bundle_sha256: str | None
    submitted_to_verra_at: datetime | None
