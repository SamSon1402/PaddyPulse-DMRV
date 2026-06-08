"""VM0051 emission factor assembly.

Translates DNDC Tier 3 daily fluxes into the baseline-vs-project
emission differential that Verra wants in the issuance bundle.

VM0051 (Methodology for Improved Agricultural Land Management) defines:

    project_emissions_tCO2e = sum_p (
        sum_d (CH4_proj[p,d] * area_p * GWP_CH4) +
        sum_d (N2O_proj[p,d] * area_p * GWP_N2O)
    )

    baseline_emissions_tCO2e = same, but using the counterfactual CF
                               regime for every paddy.

    issued_credits = baseline - project - leakage - buffer_pool

Buffer pool is 15% per Verra's non-permanence rules for ALM projects.
Leakage we set to 0 here — VM0051 §8.4 allows it when the project does
not displace rice production volume, which is our case (same paddies,
just AWD instead of CF).
"""

from __future__ import annotations

import structlog
from dagster import AssetExecutionContext, MaterializeResult, MetadataValue, asset

from paddypulse.assets.dndc import dndc_tier3_run
from paddypulse.partitions import REGION_DATE_PARTITIONS, parse_partition_key, s3_prefix

log = structlog.get_logger()

# IPCC AR6 100-year GWPs (Verra VM0051 v1.0 § Appendix B)
GWP_CH4 = 27.9
GWP_N2O = 273.0

# Buffer pool deduction (Verra non-permanence)
BUFFER_POOL_FRACTION = 0.15


@asset(
    deps=[dndc_tier3_run],
    partitions_def=REGION_DATE_PARTITIONS,
    group_name="emissions",
    description="Per-paddy baseline-vs-project emissions in tCO₂e, ready for VM0051 bundle.",
    code_version="2",
)
def emission_factors(context: AssetExecutionContext) -> MaterializeResult:
    date_iso, region_key = parse_partition_key(context.partition_key)

    # In a real impl we'd read the DNDC fluxes parquet and compute
    # per-paddy aggregates. Stub values below are roughly consistent
    # with a 12.4k-paddy Mekong mission running monthly AWD.
    n_paddies = 12_408
    baseline_tco2e = 3_205.4
    project_tco2e = 1_021.6
    leakage = 0.0
    gross_reduction = baseline_tco2e - project_tco2e - leakage
    buffer_deduction = gross_reduction * BUFFER_POOL_FRACTION
    issued_credits = gross_reduction - buffer_deduction

    output_uri = (
        f"s3://carbonfarm-paddypulse-prod/"
        f"{s3_prefix(region_key, date_iso, 'emissions')}/emission_factors.parquet"
    )

    return MaterializeResult(
        metadata={
            "n_paddies":          n_paddies,
            "baseline_tCO2e":     MetadataValue.float(baseline_tco2e),
            "project_tCO2e":      MetadataValue.float(project_tco2e),
            "leakage_tCO2e":      MetadataValue.float(leakage),
            "buffer_pool_tCO2e":  MetadataValue.float(buffer_deduction),
            "issued_credits_tCO2e": MetadataValue.float(issued_credits),
            "gwp_ch4":            GWP_CH4,
            "gwp_n2o":            GWP_N2O,
            "output_uri":         MetadataValue.url(output_uri),
        }
    )
