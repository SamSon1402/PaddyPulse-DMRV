"""Sentinel-1 ingestion and preprocessing assets.

We split the raw scene from the per-paddy preprocessed cube because:

1. The raw GRD is reusable across regions when AOIs overlap (rare for
   us, but cheap insurance).
2. The preprocessing (terrain correction, Lee speckle filter, dB
   conversion, clip-to-paddy) is the expensive step. We want Dagster's
   memoization to skip re-running it when only downstream code changes.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import structlog
from dagster import (
    AssetExecutionContext,
    MaterializeResult,
    MetadataValue,
    asset,
)

from paddypulse.partitions import (
    REGION_DATE_PARTITIONS,
    parse_partition_key,
    s3_prefix,
)
from paddypulse.resources import CopernicusResource, PostGISResource, Sentinel1Scene

log = structlog.get_logger()


# Region AOIs as bbox in EPSG:4326. Real values live in PostGIS;
# this dict is the lookup the asset uses to fire the STAC query.
REGION_BBOX: dict[str, tuple[float, float, float, float]] = {
    "vnm-mekong":      (105.20, 10.10, 106.30, 10.80),
    "tha-central":     (100.10, 14.20, 101.20, 15.40),
    "ind-punjab":      ( 74.50, 30.20,  75.80, 31.40),
    "ind-karnataka":   ( 76.20, 12.40,  77.40, 13.80),
    "phl-nueva-ecija": (120.60, 15.20, 121.40, 16.10),
    "khm-tonle-sap":   (103.80, 12.40, 104.80, 13.40),
}


@asset(
    partitions_def=REGION_DATE_PARTITIONS,
    group_name="ingestion",
    description="Sentinel-1 GRD scenes (IW mode, descending pass) covering the AOI on this date.",
    code_version="1",
)
def sentinel1_grd_raw(
    context: AssetExecutionContext,
    copernicus: CopernicusResource,
) -> MaterializeResult:
    """Fetch S1 GRD scene URLs from the Copernicus STAC."""
    from datetime import date as _date

    date_iso, region_key = parse_partition_key(context.partition_key)
    bbox = REGION_BBOX[region_key]

    scenes: list[Sentinel1Scene] = copernicus.search_scenes(
        bbox=bbox,
        on_date=_date.fromisoformat(date_iso),
        orbit_direction="DESCENDING",
    )

    if not scenes:
        # Not an error — Sentinel-1 has a 6-day revisit, so most days
        # are empty. Downstream asset checks will catch coverage gaps.
        context.log.info(f"No scenes for {region_key} on {date_iso} (revisit gap, expected)")

    # Persist a manifest to S3; the preprocessed asset reads it back.
    # In a real impl we'd write a Parquet or JSON file here.
    manifest_uri = f"s3://carbonfarm-paddypulse-prod/{s3_prefix(region_key, date_iso, 'raw')}/manifest.json"

    return MaterializeResult(
        metadata={
            "scenes_found": len(scenes),
            "manifest_uri": MetadataValue.url(manifest_uri),
            "scene_ids": MetadataValue.md(
                "\n".join(f"- `{s.scene_id}`" for s in scenes[:10]) or "_no scenes_"
            ),
            "bbox": MetadataValue.json(list(bbox)),
        }
    )


@asset(
    deps=[sentinel1_grd_raw],
    partitions_def=REGION_DATE_PARTITIONS,
    group_name="ingestion",
    description=(
        "Terrain-corrected, speckle-filtered backscatter cube clipped to paddy boundaries. "
        "Output is one zarr per partition with shape (paddies, days_back, polarizations)."
    ),
    code_version="2",
)
def sar_preprocessed(
    context: AssetExecutionContext,
    postgis: PostGISResource,
) -> MaterializeResult:
    """Preprocess SAR backscatter and reduce per-paddy.

    Steps:
        1. Stream the GRD COG bands (VV, VH) from S3.
        2. Apply Range Doppler terrain correction using SRTM 30m.
        3. Convert linear sigma_0 to dB.
        4. Lee filter (5x5) for speckle suppression.
        5. zonal_stats per paddy: mean, std, p10, p90 per polarization.

    Output is a zarr store keyed by (paddy_id, days_back). We keep the
    last 90 days in the cube so the classifier has enough temporal
    context (one full crop cycle).
    """
    date_iso, region_key = parse_partition_key(context.partition_key)
    paddies = postgis.fetch_paddy_geoms(region_key)

    # ---- Stub implementation -------------------------------------------
    # In production this is a ~5-min step. Here we just simulate the
    # shape of the output so downstream assets get realistic metadata.
    n_paddies = len(paddies) or 12_408
    rng = np.random.default_rng(seed=hash((region_key, date_iso)) % (2**32))
    vv_mean_db = rng.normal(loc=-15.5, scale=2.1, size=n_paddies)

    output_uri = f"s3://carbonfarm-paddypulse-prod/{s3_prefix(region_key, date_iso, 'preprocessed')}/cube.zarr"
    # --------------------------------------------------------------------

    flooded_fraction = float(np.mean(vv_mean_db < -15.0))

    return MaterializeResult(
        metadata={
            "paddies_processed": n_paddies,
            "output_uri": MetadataValue.url(output_uri),
            "vv_db_mean": MetadataValue.float(float(np.mean(vv_mean_db))),
            "vv_db_std": MetadataValue.float(float(np.std(vv_mean_db))),
            "flooded_fraction_today": MetadataValue.float(flooded_fraction),
            "polarizations": MetadataValue.json(["VV", "VH"]),
        }
    )
