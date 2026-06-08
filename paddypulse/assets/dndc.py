"""DNDC Tier 3 biogeochemical model run, via Dagster Pipes.

DNDC (Denitrification-Decomposition) is a Fortran model maintained by
UNH and integrated with our pipeline via the Regrow Ag partnership. We
don't run it in-process for two reasons:

1. It's a Fortran binary with its own libc requirements; we don't want
   it as a Python dependency.
2. Per the Verra VM0051 methodology (and the partnership terms), the
   Tier 3 run needs to be reproducible from a fixed input bundle. Pipes
   gives us structured stdin/stdout/log capture for free, which is
   exactly the audit trail Verra wants to see.

The actual DNDC executable is wrapped by ``paddypulse/dndc/run_dndc.py``
which is what ``PipesSubprocessClient`` invokes.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

import structlog
from dagster import (
    AssetExecutionContext,
    MaterializeResult,
    MetadataValue,
    PipesSubprocessClient,
    asset,
)

from paddypulse.assets.classification import water_regime_clf
from paddypulse.partitions import REGION_DATE_PARTITIONS, parse_partition_key, s3_prefix

log = structlog.get_logger()


@asset(
    deps=[water_regime_clf],
    partitions_def=REGION_DATE_PARTITIONS,
    group_name="emissions",
    description=(
        "DNDC Tier 3 biogeochemical model run. Inputs: per-paddy water "
        "regime + soil + weather. Output: daily methane flux (kg CH4/ha/day) "
        "for the monthly window. Run as a subprocess via Dagster Pipes."
    ),
    code_version="2",
)
def dndc_tier3_run(
    context: AssetExecutionContext,
    pipes_subprocess_client: PipesSubprocessClient,
) -> MaterializeResult:
    date_iso, region_key = parse_partition_key(context.partition_key)

    work_dir = Path(os.environ.get("DNDC_WORK_DIR", "/tmp/paddypulse-dndc"))
    work_dir.mkdir(parents=True, exist_ok=True)

    # ---- Assemble the DNDC input bundle -------------------------------
    # In a real impl we'd:
    #   - read water_regime_clf predictions from S3
    #   - join paddy soil profiles from PostGIS
    #   - join AgERA5 weather for the simulation window
    #   - serialize per-paddy NetCDFs
    # For the skeleton we drop a small JSON manifest that the subprocess
    # script knows how to read.
    bundle_dir = work_dir / f"{region_key}_{date_iso}"
    bundle_dir.mkdir(parents=True, exist_ok=True)

    config = {
        "region_key": region_key,
        "simulation_date": date_iso,
        "window_days": 28,                       # monthly Verra window
        "n_paddies": 12_408,
        "soil_database_uri": f"s3://carbonfarm-paddypulse-prod/static/soil/{region_key}.nc",
        "weather_uri": f"s3://carbonfarm-paddypulse-prod/static/agera5/{region_key}/{date_iso[:7]}.nc",
        "predictions_uri": (
            f"s3://carbonfarm-paddypulse-prod/"
            f"{s3_prefix(region_key, date_iso, 'classifier')}/predictions.parquet"
        ),
        "output_dir": str(bundle_dir / "out"),
    }
    (bundle_dir / "config.json").write_text(json.dumps(config, indent=2))

    # ---- Launch DNDC subprocess via Pipes -----------------------------
    # `PipesSubprocessClient.run` returns a context with reported
    # materializations + logs from the subprocess. The subprocess uses
    # `dagster_pipes.PipesContext` to push them back.
    binary = os.environ.get("DNDC_BINARY_PATH", "python")
    runner_script = Path(__file__).parent.parent / "dndc" / "run_dndc.py"

    invocation = pipes_subprocess_client.run(
        command=[binary, str(runner_script), "--config", str(bundle_dir / "config.json")],
        context=context,
        extras={
            "region_key": region_key,
            "simulation_date": date_iso,
        },
    )

    # Subprocess pushed structured metadata via PipesContext; surface it.
    results = invocation.get_materialize_result()
    sub_meta = results.metadata or {}

    output_uri = (
        f"s3://carbonfarm-paddypulse-prod/"
        f"{s3_prefix(region_key, date_iso, 'dndc')}/fluxes.parquet"
    )

    return MaterializeResult(
        metadata={
            **sub_meta,
            "config_uri": MetadataValue.path(str(bundle_dir / "config.json")),
            "output_uri": MetadataValue.url(output_uri),
            "window_days": 28,
        }
    )
