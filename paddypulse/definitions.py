"""Dagster Definitions — the entrypoint Dagster's CLI/UI loads.

    dagster dev -m paddypulse.definitions

Wires assets + resources + schedules + sensors into one ``Definitions``
object. Splitting into modules keeps the asset graph readable; only
this one file knows about all of them.
"""

from __future__ import annotations

import os

from dagster import Definitions, EnvVar, PipesSubprocessClient

from paddypulse.assets import ALL_ASSETS, ALL_ASSET_CHECKS
from paddypulse.resources import CopernicusResource, PostGISResource
from paddypulse.schedules import monthly_verra_issuance, monthly_issuance_job
from paddypulse.sensors import new_sentinel_scene_sensor, ingest_job


defs = Definitions(
    assets=ALL_ASSETS,
    asset_checks=ALL_ASSET_CHECKS,
    jobs=[monthly_issuance_job, ingest_job],
    schedules=[monthly_verra_issuance],
    sensors=[new_sentinel_scene_sensor],
    resources={
        "postgis": PostGISResource(
            sync_database_url=EnvVar("SYNC_DATABASE_URL"),
        ),
        "copernicus": CopernicusResource(
            stac_url=EnvVar("COPERNICUS_STAC_URL"),
            client_id=EnvVar("COPERNICUS_CLIENT_ID"),
            client_secret=EnvVar("COPERNICUS_CLIENT_SECRET"),
        ),
        "pipes_subprocess_client": PipesSubprocessClient(),
    },
)
