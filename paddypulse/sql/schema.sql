-- ============================================================================
-- PaddyPulse-DMRV  ·  PostgreSQL + PostGIS schema
-- ============================================================================
-- Conventions
--   * Snake_case everywhere. Plural table names. Singular column names.
--   * All timestamps stored as `timestamptz`.
--   * Money/currency columns use `numeric(18, 6)` (never floats).
--   * Geometry is EPSG:4326 for boundaries; reprojection happens in the
--     SAR preprocessing step, not at storage.
-- ============================================================================

CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS pgcrypto;          -- gen_random_uuid()
CREATE EXTENSION IF NOT EXISTS btree_gist;        -- exclusion constraints


-- ----------------------------------------------------------------------------
-- Regions  (one row per geographical AOI we monitor)
-- ----------------------------------------------------------------------------
CREATE TABLE regions (
    region_key       text PRIMARY KEY,
    label            text NOT NULL,
    country_iso3     char(3) NOT NULL,
    aoi              geometry(MultiPolygon, 4326) NOT NULL,
    sentinel_orbit   int,                          -- preferred relative orbit
    crop_calendar_id text,
    created_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX regions_aoi_gix ON regions USING GIST (aoi);


-- ----------------------------------------------------------------------------
-- Missions  (one row per customer × region engagement)
-- ----------------------------------------------------------------------------
CREATE TABLE missions (
    mission_id           text PRIMARY KEY,           -- e.g. mars-vnm-mkd-2026
    customer             text NOT NULL,
    region_key           text NOT NULL REFERENCES regions(region_key),
    registry             text NOT NULL CHECK (
        registry IN ('Verra VM0051', 'Gold Standard dMRV', 'Article 6.2')
    ),
    verra_project_id     text,
    cycle                text NOT NULL CHECK (
        cycle IN ('monthly', 'bi-monthly', 'quarterly', 'annual', 'onboarding')
    ),
    status               text NOT NULL CHECK (
        status IN ('on-track', 'at-risk', 'blocked', 'onboarding')
    ),
    csm_user_id          text,
    fde_user_id          text,
    requirements         text NOT NULL DEFAULT '',
    next_issuance_date   date,
    active               boolean NOT NULL DEFAULT TRUE,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX missions_region_idx ON missions(region_key) WHERE active;
CREATE INDEX missions_status_idx ON missions(status)     WHERE active;


-- ----------------------------------------------------------------------------
-- Paddies  (individual rice fields under management)
-- ----------------------------------------------------------------------------
CREATE TABLE paddies (
    paddy_id          text PRIMARY KEY,         -- e.g. VNM-MKD-7421
    region_key        text NOT NULL REFERENCES regions(region_key),
    farmer_id         text,
    geom              geometry(Polygon, 4326) NOT NULL,
    area_ha           numeric(8, 4) NOT NULL,
    crop_calendar_id  text,
    soil_type_code    text,
    active            boolean NOT NULL DEFAULT TRUE,
    enrolled_at       date NOT NULL,
    created_at        timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX paddies_geom_gix    ON paddies USING GIST (geom);
CREATE INDEX paddies_region_idx  ON paddies(region_key) WHERE active;
CREATE INDEX paddies_farmer_idx  ON paddies(farmer_id);


-- ----------------------------------------------------------------------------
-- Water regime predictions  (per paddy × Sentinel pass)
-- ----------------------------------------------------------------------------
CREATE TABLE water_regime_predictions (
    paddy_id     text NOT NULL REFERENCES paddies(paddy_id),
    pred_date    date NOT NULL,
    regime       text NOT NULL CHECK (regime IN ('AWD', 'CF')),
    proba_awd    numeric(5, 4) NOT NULL,
    model_version text NOT NULL,
    dagster_run_id text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (paddy_id, pred_date)
);

CREATE INDEX wrp_pred_date_idx ON water_regime_predictions(pred_date);


-- ----------------------------------------------------------------------------
-- Farmer-reported diaries  (ground truth for training + validation)
-- ----------------------------------------------------------------------------
CREATE TABLE water_regime_reports (
    report_id       uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    paddy_id        text NOT NULL REFERENCES paddies(paddy_id),
    reported_at     timestamptz NOT NULL,
    regime          text NOT NULL CHECK (regime IN ('AWD', 'CF')),
    drainage_events int NOT NULL DEFAULT 0,
    reporter        text NOT NULL,                -- 'farmer' | 'field_officer'
    note            text
);

CREATE INDEX wrr_paddy_date_idx ON water_regime_reports(paddy_id, reported_at);


-- ----------------------------------------------------------------------------
-- Issuance bundles  (one row per cycle per mission)
-- ----------------------------------------------------------------------------
CREATE TABLE issuance_bundles (
    bundle_id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    mission_id             text NOT NULL REFERENCES missions(mission_id),
    cycle_start            date NOT NULL,
    cycle_end              date NOT NULL,
    baseline_tco2e         numeric(14, 4) NOT NULL,
    project_tco2e          numeric(14, 4) NOT NULL,
    leakage_tco2e          numeric(14, 4) NOT NULL DEFAULT 0,
    buffer_pool_tco2e      numeric(14, 4) NOT NULL,
    issued_credits_tco2e   numeric(14, 4) NOT NULL,
    bundle_uri             text,
    bundle_sha256          text,
    dagster_run_id         text,
    submitted_at           timestamptz,           -- NULL = open cycle
    verra_response         jsonb,
    created_at             timestamptz NOT NULL DEFAULT now(),

    -- A mission can't have overlapping open cycles
    EXCLUDE USING GIST (
        mission_id WITH =,
        daterange(cycle_start, cycle_end, '[]') WITH &&
    ) WHERE (submitted_at IS NULL),

    CHECK (cycle_end >= cycle_start),
    CHECK (issued_credits_tco2e >= 0)
);

CREATE INDEX ib_mission_idx ON issuance_bundles(mission_id, cycle_end DESC);


-- ----------------------------------------------------------------------------
-- Dagster materializations  (projection of Dagster's event log)
-- ----------------------------------------------------------------------------
-- Written by a side process that tails the Dagster event log so the API
-- can query partition status without going through dagster-graphql.
CREATE TABLE dagster_materializations (
    asset_key      text NOT NULL,
    region_key     text NOT NULL,
    date           date NOT NULL,
    status         text NOT NULL CHECK (
        status IN ('materialized', 'running', 'failed', 'missing')
    ),
    last_updated   timestamptz NOT NULL,
    dagster_run_id text,
    metadata       jsonb NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (asset_key, region_key, date)
);

CREATE INDEX dm_status_idx ON dagster_materializations(status, last_updated DESC);


-- ============================================================================
-- Useful views
-- ============================================================================

-- Mission health rollup — one row per mission, with current partition coverage
CREATE OR REPLACE VIEW mission_health AS
SELECT
    m.mission_id,
    m.customer,
    m.region_key,
    m.status,
    m.next_issuance_date,
    COUNT(DISTINCT p.paddy_id) AS paddies_count,
    COUNT(*) FILTER (
        WHERE dm.status = 'materialized'
        AND dm.asset_key = 'verra_issuance_pkg'
        AND dm.date >= current_date - INTERVAL '30 days'
    )::int AS issuance_partitions_last_30d
FROM missions m
LEFT JOIN paddies p
    ON p.region_key = m.region_key AND p.active = TRUE
LEFT JOIN dagster_materializations dm
    ON dm.region_key = m.region_key
WHERE m.active = TRUE
GROUP BY m.mission_id;


-- Paddy-with-disagreeing-neighbors  — feeds AWDSentinel-Validator
CREATE OR REPLACE VIEW paddy_neighbor_disagreement AS
SELECT
    p.paddy_id,
    p.region_key,
    wp.pred_date,
    wp.regime                                   AS regime_pred,
    wp.proba_awd,
    COUNT(n.paddy_id)                           AS neighbors_within_500m,
    mode() WITHIN GROUP (ORDER BY wn.regime)    AS neighbor_mode_regime,
    COUNT(*) FILTER (WHERE wn.regime <> wp.regime) AS neighbors_disagreeing
FROM paddies p
JOIN water_regime_predictions wp
    ON wp.paddy_id = p.paddy_id
JOIN paddies n
    ON n.region_key = p.region_key
   AND ST_DWithin(p.geom::geography, n.geom::geography, 500)
   AND n.paddy_id <> p.paddy_id
JOIN water_regime_predictions wn
    ON wn.paddy_id  = n.paddy_id
   AND wn.pred_date = wp.pred_date
GROUP BY p.paddy_id, p.region_key, wp.pred_date, wp.regime, wp.proba_awd;
