"""Schedules.

The big one is ``monthly_verra_issuance`` — at 04:00 UTC on day 1 of
each month, materialize the issuance bundle for every region for the
last day of the previous month. That's the bundle that gets POSTed to
Verra (separate ops job, not in this skeleton).

We pick 04:00 UTC because:

- Sentinel-1 over our AOIs lands by 02:00 UTC at the latest.
- Verra's registry API observes EU business hours; submitting at 04:00
  UTC means an issuance is on a Verra reviewer's queue by 09:00 CET.
"""

from __future__ import annotations

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    RunRequest,
    ScheduleEvaluationContext,
    define_asset_job,
    schedule,
)

from paddypulse.assets import verra_issuance_pkg
from paddypulse.partitions import REGION_PARTITIONS

monthly_issuance_job = define_asset_job(
    name="monthly_verra_issuance_job",
    selection=AssetSelection.assets(verra_issuance_pkg).upstream(),
    description="Backfill the full lineage for the last day of the previous month.",
)


@schedule(
    job=monthly_issuance_job,
    cron_schedule="0 4 1 * *",     # 04:00 UTC on the 1st of every month
    default_status=DefaultScheduleStatus.RUNNING,
    description=(
        "Materialize verra_issuance_pkg for each region on the last day "
        "of the previous month. This is the bundle Verra reviews."
    ),
)
def monthly_verra_issuance(context: ScheduleEvaluationContext):
    from datetime import date, timedelta

    today = context.scheduled_execution_time.date()
    last_day_prev_month = today.replace(day=1) - timedelta(days=1)
    date_key = last_day_prev_month.isoformat()

    for region in REGION_PARTITIONS.get_partition_keys():
        yield RunRequest(
            run_key=f"verra-monthly-{region}-{date_key}",
            partition_key=f"{date_key}|{region}",
            tags={
                "cycle": "monthly",
                "region": region,
                "issuance_date": date_key,
            },
        )
