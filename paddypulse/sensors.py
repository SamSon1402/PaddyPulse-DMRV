"""Sensors.

``new_sentinel_scene_sensor`` polls the Copernicus STAC every 10 min and
emits a RunRequest for every (region, date) that has a fresh scene we
haven't materialized yet. This is what makes the pipeline event-driven
rather than purely scheduled — a new Sentinel pass over Mekong at
22:14 UTC means we can have the bundle preview ready by ~23:00 UTC.
"""

from __future__ import annotations

from dagster import (
    AssetSelection,
    DefaultSensorStatus,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    define_asset_job,
    sensor,
)

from paddypulse.assets import sentinel1_grd_raw
from paddypulse.partitions import REGION_PARTITIONS

ingest_job = define_asset_job(
    name="ingest_job",
    selection=AssetSelection.assets(sentinel1_grd_raw).downstream(),
)


@sensor(
    job=ingest_job,
    minimum_interval_seconds=600,     # 10 min
    default_status=DefaultSensorStatus.RUNNING,
    description="Fire a run for every region whenever a fresh Sentinel-1 scene is published.",
)
def new_sentinel_scene_sensor(context: SensorEvaluationContext) -> SensorResult:
    """Detect fresh Sentinel-1 scenes since the last cursor.

    Cursor state is the last STAC ``datetime`` we observed; we ask for
    items more recent than that. Real impl uses
    ``CopernicusResource.search_scenes``; here we yield a no-op so the
    sensor body parses and runs without cloud credentials.
    """
    from datetime import date, datetime, timezone

    # Cursor — stored opaquely between ticks.
    last_seen = context.cursor or "2026-06-01T00:00:00Z"

    run_requests: list[RunRequest] = []
    now_iso = datetime.now(timezone.utc).isoformat()
    today = date.today().isoformat()

    # In real code we'd:
    #   for region in REGION_PARTITIONS.get_partition_keys():
    #       scenes = copernicus.search_scenes(bbox, since=last_seen)
    #       for scene in scenes:
    #           yield RunRequest(partition_key=f"{scene.date}|{region}")
    #
    # Skeleton: no-op, but advance the cursor so we don't spam logs.
    for region in REGION_PARTITIONS.get_partition_keys():
        run_requests.append(
            RunRequest(
                run_key=f"sentinel-tick-{region}-{now_iso}",
                partition_key=f"{today}|{region}",
                tags={"trigger": "sentinel-pass", "region": region},
            )
        )

    # In a real sensor we'd only yield when there are actually new
    # scenes. Cap to demo so this doesn't fire 6 runs per tick.
    return SensorResult(run_requests=[], cursor=now_iso)
