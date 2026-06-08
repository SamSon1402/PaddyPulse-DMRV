"""Partition definitions.

We partition every downstream asset by (region, date). This gives us:

- Per-customer isolation. A backfill for Vietnam doesn't block Thailand.
- Easy reasoning about Verra issuance windows (a monthly window =
  collapse 28-31 daily partitions for one region).
- Cheap parallelism via Dagster's MultiPartitionsDefinition.

The region keys are stable identifiers that also appear in the PostGIS
`regions` table and in the Verra project registry. Don't rename them.
"""

from __future__ import annotations

from dagster import (
    DailyPartitionsDefinition,
    MultiPartitionsDefinition,
    StaticPartitionsDefinition,
)

# Sentinel-1 began routine acquisitions over our AOIs in 2017, but we
# only care about cycles from 2024 (Mars contract start).
DAILY_PARTITIONS = DailyPartitionsDefinition(start_date="2024-01-01")

# Region keys match the `regions.region_key` column in PostGIS and the
# `mission_id` prefix in MissionForge. Adding a region = onboarding a
# new customer mission; keep this in sync with the `missions` table.
REGION_PARTITIONS = StaticPartitionsDefinition(
    [
        "vnm-mekong",        # Mars · Vietnam Mekong Delta
        "tha-central",       # Ebro · Thailand Central Plain
        "ind-punjab",        # Partners in Prosperity · Punjab pilot
        "ind-karnataka",     # InQube · Karnataka
        "phl-nueva-ecija",   # Danone · Philippines (Q3 2026 launch)
        "khm-tonle-sap",     # UNDP Article 6.2 · Cambodia
    ]
)

# Compose. Every asset that depends on a specific paddy-day will use
# this as its `partitions_def`.
REGION_DATE_PARTITIONS = MultiPartitionsDefinition(
    {
        "date": DAILY_PARTITIONS,
        "region": REGION_PARTITIONS,
    }
)


def parse_partition_key(key: str) -> tuple[str, str]:
    """Split a multi-partition key into (date_iso, region_key).

    Dagster encodes multi-partition keys as ``{date}|{region}``. We need
    to split these in a couple of places (SQL queries, S3 paths) so this
    is the canonical parser. Keep all the splitting logic here.
    """
    if "|" not in key:
        raise ValueError(f"Not a multi-partition key: {key!r}")
    a, b = key.split("|", 1)
    # Dagster doesn't guarantee dimension order across versions, so be
    # defensive: the ISO date is the one with hyphens-and-digits-only.
    if a.replace("-", "").isdigit():
        return a, b
    return b, a


def s3_prefix(region_key: str, date_iso: str, kind: str) -> str:
    """Canonical S3 prefix for an artifact.

    ``kind`` is one of ``raw``, ``preprocessed``, ``classifier``,
    ``dndc``, ``emissions``, ``issuance``.
    """
    yyyy, mm, _ = date_iso.split("-")
    return f"paddypulse/{kind}/region={region_key}/year={yyyy}/month={mm}/date={date_iso}"
