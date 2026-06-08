"""Tests for paddypulse.partitions.

One example to demonstrate the testing pattern. In a real repo this is
~30 small tests + integration tests against a temporary Postgres.
"""

from __future__ import annotations

import pytest

from paddypulse.partitions import (
    REGION_DATE_PARTITIONS,
    REGION_PARTITIONS,
    parse_partition_key,
    s3_prefix,
)


class TestParsePartitionKey:
    """``parse_partition_key`` is the single splitter for multi-partition keys."""

    @pytest.mark.parametrize(
        "key, expected",
        [
            ("2026-06-08|vnm-mekong",        ("2026-06-08", "vnm-mekong")),
            ("vnm-mekong|2026-06-08",        ("2026-06-08", "vnm-mekong")),
            ("2024-01-01|tha-central",       ("2024-01-01", "tha-central")),
            ("2026-12-31|khm-tonle-sap",     ("2026-12-31", "khm-tonle-sap")),
        ],
    )
    def test_parses_known_keys(self, key: str, expected: tuple[str, str]) -> None:
        assert parse_partition_key(key) == expected

    def test_rejects_single_dim_key(self) -> None:
        with pytest.raises(ValueError, match="multi-partition"):
            parse_partition_key("2026-06-08")

    def test_dimension_order_is_resilient(self) -> None:
        """Dagster has historically flipped multi-partition dim order
        between major versions. ``parse_partition_key`` recovers either way."""
        a = parse_partition_key("2026-06-08|vnm-mekong")
        b = parse_partition_key("vnm-mekong|2026-06-08")
        assert a == b


class TestS3Prefix:
    def test_partitions_by_region_year_month(self) -> None:
        assert s3_prefix("vnm-mekong", "2026-06-08", "preprocessed") == (
            "paddypulse/preprocessed/region=vnm-mekong/year=2026/month=06/date=2026-06-08"
        )

    def test_kind_is_first_dimension(self) -> None:
        # We want all `raw` data co-located across regions for cheap
        # cross-region S3 lifecycle policies (older raw scenes → Glacier).
        a = s3_prefix("vnm-mekong", "2026-06-08", "raw")
        b = s3_prefix("tha-central", "2026-06-08", "raw")
        assert a.startswith("paddypulse/raw/")
        assert b.startswith("paddypulse/raw/")


class TestRegionPartitions:
    def test_all_known_regions_present(self) -> None:
        keys = set(REGION_PARTITIONS.get_partition_keys())
        assert {"vnm-mekong", "tha-central", "ind-punjab", "ind-karnataka"} <= keys

    def test_multi_partition_keyspace_is_cartesian(self) -> None:
        # 6 regions × N days = 6N partitions. We don't enumerate the full
        # space here, just confirm the structure.
        dims = REGION_DATE_PARTITIONS.partitions_defs
        names = {pd.name for pd in dims}
        assert names == {"date", "region"}
