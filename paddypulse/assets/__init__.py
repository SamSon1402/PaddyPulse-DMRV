"""All assets, in topological order."""

from paddypulse.assets.classification import water_regime_clf, awd_fraction_in_bounds
from paddypulse.assets.dndc import dndc_tier3_run
from paddypulse.assets.emissions import emission_factors
from paddypulse.assets.issuance import verra_issuance_pkg
from paddypulse.assets.sentinel import sar_preprocessed, sentinel1_grd_raw

ALL_ASSETS = [
    sentinel1_grd_raw,
    sar_preprocessed,
    water_regime_clf,
    dndc_tier3_run,
    emission_factors,
    verra_issuance_pkg,
]

ALL_ASSET_CHECKS = [
    awd_fraction_in_bounds,
]

__all__ = [
    "ALL_ASSETS",
    "ALL_ASSET_CHECKS",
    "sentinel1_grd_raw",
    "sar_preprocessed",
    "water_regime_clf",
    "dndc_tier3_run",
    "emission_factors",
    "verra_issuance_pkg",
]
