# PaddyPulse-DMRV

High-frequency Digital Measurement, Reporting & Verification (dMRV) pipeline for rice methane carbon credits — built around Verra's February 2026 approval of monthly issuance cycles under VM0051.

> **Note on scope.** This repo is intentionally *not* a full implementation. It's a working skeleton showing how the orchestration, ML, geospatial, and customer-API layers fit together — enough to make architecture decisions concrete. Inference code, model training, full Verra payload assembly, and most tests are stubbed.

## What the pipeline does

For every Sentinel-1 acquisition over a rice region, every paddy partition gets re-computed end-to-end:

```
sentinel1_grd_raw ──► sar_preprocessed ──► water_regime_clf ──► dndc_tier3_run ──► emission_factors ──► verra_issuance_pkg
       │                                          ▲                                       ▲
paddy_boundaries ─────────────────────────────────┴───────────────────────────────────────┘
```

Six Dagster assets, partitioned on `(region × date)`. The DNDC Tier 3 biogeochemical model runs as an external process via Dagster Pipes (it's a Fortran binary; we don't want it in our Python venv). Outputs are bundled to Verra's VM0051 dMRV JSON-LD schema.

## Stack

| Layer            | Tech                                          |
|------------------|-----------------------------------------------|
| Orchestration    | Dagster (assets, multi-partitions, Pipes)     |
| Storage          | PostgreSQL + PostGIS                          |
| Geospatial       | rasterio, xarray, shapely, GDAL               |
| ML               | scikit-learn (XGBoost classifier)             |
| External model   | Regrow DNDC Tier 3 (subprocess via Pipes)     |
| Customer API     | FastAPI + asyncpg                             |
| Object storage   | S3 (Sentinel scenes + intermediate rasters)   |

## Layout

```
paddypulse/
├── definitions.py          Dagster Definitions entrypoint
├── partitions.py           region × date multi-partition
├── assets/
│   ├── sentinel.py         SAR ingest + preprocess
│   ├── classification.py   water regime (AWD vs CF)
│   ├── dndc.py             Tier 3 run via Pipes
│   ├── emissions.py        VM0051 emission factors
│   └── issuance.py         Verra bundle assembly
├── resources/
│   ├── postgis.py          PostGIS connection resource
│   └── copernicus.py       Sentinel-1 STAC client
├── models/
│   └── water_regime.py     classifier training + features
├── dndc/
│   └── run_dndc.py         Pipes-compatible subprocess script
├── schedules.py            monthly issuance schedule
├── sensors.py              new-scene sensor
├── sql/schema.sql          PostGIS DDL
└── api/                    FastAPI service (ops + CSM dashboards)
    ├── main.py
    └── routes/
        ├── missions.py
        ├── partitions.py
        └── issuance.py
```

## Running locally

```bash
# Install
poetry install

# Bring up Postgres+PostGIS
docker compose up -d postgis

# Apply schema
psql $DATABASE_URL -f paddypulse/sql/schema.sql

# Start Dagster UI
dagster dev -m paddypulse.definitions

# In another shell — start API
uvicorn paddypulse.api.main:app --reload --port 8080
```

## Materializing a single partition

```bash
dagster asset materialize --select verra_issuance_pkg \
  --partition '2026-06-08|vnm-mekong'
```

## Why these design choices

- **Multi-partitions `(region × date)`** keeps backfills per-customer-isolated. A schema break in the Vietnam pipeline doesn't block Thailand's monthly issuance.
- **Dagster Pipes for DNDC** — Tier 3 DNDC is a Fortran binary with its own runtime. Pipes lets us treat it as a first-class step (logs, metadata, retries) without polluting our Python environment.
- **Asset checks at the boundaries** that matter to Verra: scene coverage ≥ 95% of paddy area, water-regime class balance within historical bounds, emission factors within VM0051 plausibility ranges.
- **FastAPI separate from Dagster** so CSMs and customer-facing dashboards aren't coupled to the orchestrator's release cycle.

## What's not in this skeleton

- The actual trained classifier (the asset reads from a `pickle` file path, the training script is shown but not run)
- The real Verra JSON-LD schema (we use a representative subset)
- Authentication on the API (would use OAuth2 + customer scopes in production)
- Pytest suite (one example test included)
- Terraform / k8s manifests
- Superset dashboards (would point at the PostGIS read-replica)
