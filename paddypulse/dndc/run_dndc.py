"""Subprocess wrapper around the DNDC Tier 3 binary.

This script is invoked by ``PipesSubprocessClient`` (see
``paddypulse/assets/dndc.py``). It reads a config JSON, runs the
Fortran DNDC binary, parses its CSV output, and reports back to Dagster
via the Pipes context.

Run standalone:
    python -m paddypulse.dndc.run_dndc --config /path/to/config.json
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

# `dagster_pipes` is a lightweight package with no Dagster dependency.
# It's safe to install in the DNDC container alongside the Fortran binary.
from dagster_pipes import (
    PipesContext,
    PipesEnvVarParamsLoader,
    open_dagster_pipes,
)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, type=Path)
    args = parser.parse_args()

    config = json.loads(args.config.read_text())

    with open_dagster_pipes(params_loader=PipesEnvVarParamsLoader()) as pipes:
        pipes.log.info(
            f"Starting DNDC Tier 3 for region={config['region_key']} "
            f"date={config['simulation_date']} (n={config['n_paddies']} paddies)"
        )

        # ---- Run the actual Fortran binary -----------------------------
        # In production: `/opt/dndc/bin/dndc_tier3 --config config.json`
        # Stub: simulate a run that takes seconds, not the real ~12 min.
        result = _run_dndc_stub(config, pipes)

        # ---- Report back to Dagster ------------------------------------
        pipes.report_asset_materialization(
            metadata={
                "ch4_kg_per_ha_day_mean":  result["ch4_mean"],
                "ch4_kg_per_ha_day_p95":   result["ch4_p95"],
                "n2o_kg_per_ha_day_mean":  result["n2o_mean"],
                "dndc_runtime_seconds":    result["runtime_s"],
                "dndc_version":            result["dndc_version"],
                "n_paddies":               config["n_paddies"],
            }
        )

        pipes.log.info(
            f"DNDC complete. CH4 mean = {result['ch4_mean']:.3f} kg/ha/day "
            f"({result['runtime_s']:.1f}s)"
        )

    return 0


def _run_dndc_stub(config: dict[str, Any], pipes: PipesContext) -> dict[str, Any]:
    """Stub. In production this is:

        proc = subprocess.run(
            ["/opt/dndc/bin/dndc_tier3", "--config", str(args.config)],
            capture_output=True, text=True, timeout=3600,
        )
        if proc.returncode != 0:
            pipes.log.error(proc.stderr)
            raise RuntimeError(f"DNDC failed: exit={proc.returncode}")
        return _parse_dndc_output(Path(config["output_dir"]))
    """
    import random
    import time

    # Simulate progress reporting back through Pipes
    for stage in ["loading soil", "loading weather", "spinup", "main run", "writing output"]:
        pipes.log.info(f"DNDC stage: {stage}")
        time.sleep(0.2)

    rng = random.Random(hash((config["region_key"], config["simulation_date"])))
    return {
        "ch4_mean":     round(rng.uniform(0.08, 0.45), 3),   # kg CH4/ha/day
        "ch4_p95":      round(rng.uniform(0.40, 0.95), 3),
        "n2o_mean":     round(rng.uniform(0.001, 0.012), 4),
        "runtime_s":    round(rng.uniform(680, 920), 1),
        "dndc_version": "DNDC-95.v2.4 (Regrow-2026.02)",
    }


if __name__ == "__main__":
    sys.exit(main())
