"""Copernicus Sentinel-1 client.

Thin wrapper around the Copernicus Data Space STAC endpoint. We query
for IW-mode GRD scenes intersecting a region's AOI on a given date,
filtered to descending pass (more consistent for time-series over rice
than mixing asc+desc).

We don't actually download the GeoTIFFs here — that's the responsibility
of the ``sentinel1_grd_raw`` asset, which streams them straight into S3
to keep memory bounded.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta

import pystac_client
from dagster import ConfigurableResource
from pydantic import Field


@dataclass(frozen=True)
class Sentinel1Scene:
    """A single Sentinel-1 GRD product."""

    scene_id: str
    acquisition_dt: datetime
    polarization: tuple[str, ...]  # e.g. ("VV", "VH")
    orbit_direction: str           # "ASCENDING" | "DESCENDING"
    relative_orbit: int
    assets: dict[str, str]         # band -> COG URL
    bbox: tuple[float, float, float, float]


class CopernicusResource(ConfigurableResource):
    """STAC client for Sentinel-1.

    Note: STAC search is by spatial+temporal bbox. For each call we
    expand the date by ±1 day to account for satellite pass timing
    that crosses midnight UTC.
    """

    stac_url: str = Field("https://catalogue.dataspace.copernicus.eu/stac")
    client_id: str | None = None
    client_secret: str | None = None

    def _client(self) -> pystac_client.Client:
        # Auth is via the Copernicus Identity service — handled by the
        # underlying httpx transport, not shown here.
        return pystac_client.Client.open(self.stac_url)

    def search_scenes(
        self,
        bbox: tuple[float, float, float, float],
        on_date: date,
        orbit_direction: str = "DESCENDING",
    ) -> list[Sentinel1Scene]:
        """Search for IW-mode GRD scenes over ``bbox`` near ``on_date``."""
        c = self._client()
        start = datetime.combine(on_date - timedelta(days=1), datetime.min.time())
        end = datetime.combine(on_date + timedelta(days=1), datetime.max.time())

        search = c.search(
            collections=["SENTINEL-1"],
            bbox=bbox,
            datetime=f"{start.isoformat()}Z/{end.isoformat()}Z",
            query={
                "sar:product_type": {"eq": "GRD"},
                "sar:instrument_mode": {"eq": "IW"},
                "sat:orbit_state": {"eq": orbit_direction.lower()},
            },
            max_items=50,
        )

        scenes: list[Sentinel1Scene] = []
        for item in search.items():
            polarizations = tuple(item.properties.get("sar:polarizations", ["VV"]))
            asset_urls = {k: v.href for k, v in item.assets.items()}
            scenes.append(
                Sentinel1Scene(
                    scene_id=item.id,
                    acquisition_dt=item.datetime,
                    polarization=polarizations,
                    orbit_direction=item.properties.get("sat:orbit_state", "").upper(),
                    relative_orbit=int(item.properties.get("sat:relative_orbit", -1)),
                    assets=asset_urls,
                    bbox=tuple(item.bbox),
                )
            )
        return scenes
