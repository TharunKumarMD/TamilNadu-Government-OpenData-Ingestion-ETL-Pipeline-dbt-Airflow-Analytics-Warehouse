-- Database initialisation script
-- Runs on first postgres container start via docker-entrypoint-initdb.d

-- Create Airflow DB
CREATE DATABASE airflow;
CREATE DATABASE metabase;

-- Create schemas in tn_warehouse
\connect tn_warehouse;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS seeds;

-- Raw tables

CREATE TABLE IF NOT EXISTS raw.rainfall_raw (
    district_name       TEXT        NOT NULL,
    year                INTEGER     NOT NULL,
    month               TEXT        NOT NULL,
    month_number        INTEGER,
    rainfall_mm         NUMERIC(8,2),
    _loaded_at          TIMESTAMPTZ DEFAULT now(),
    _run_id             TEXT,
    PRIMARY KEY (district_name, year, month)
);

CREATE TABLE IF NOT EXISTS raw.crop_yield_raw (
    district_name           TEXT        NOT NULL,
    crop_year               INTEGER     NOT NULL,
    season                  TEXT        NOT NULL,
    crop_name               TEXT        NOT NULL,
    crop_category           TEXT,
    area_hectares           NUMERIC(12,2),
    production_tonnes       NUMERIC(14,2),
    yield_kg_per_hectare    NUMERIC(10,2),
    _loaded_at              TIMESTAMPTZ DEFAULT now(),
    _run_id                 TEXT,
    PRIMARY KEY (district_name, crop_year, season, crop_name)
);

CREATE TABLE IF NOT EXISTS raw.electricity_raw (
    district_name       TEXT        NOT NULL,
    financial_year      TEXT        NOT NULL,
    month               TEXT        NOT NULL,
    month_fy_order      INTEGER,
    consumer_category   TEXT        NOT NULL,
    consumption_mu      NUMERIC(12,4),
    consumer_count      BIGINT,
    _loaded_at          TIMESTAMPTZ DEFAULT now(),
    _run_id             TEXT,
    PRIMARY KEY (district_name, financial_year, month, consumer_category)
);

-- Indexes for common query patterns
CREATE INDEX IF NOT EXISTS idx_rainfall_district_year ON raw.rainfall_raw (district_name, year);
CREATE INDEX IF NOT EXISTS idx_crop_district_year ON raw.crop_yield_raw (district_name, crop_year);
CREATE INDEX IF NOT EXISTS idx_elec_district_fy ON raw.electricity_raw (district_name, financial_year);

-- Ingest audit log
CREATE TABLE IF NOT EXISTS raw.ingest_log (
    id              SERIAL PRIMARY KEY,
    run_id          TEXT,
    dataset         TEXT,
    status          TEXT,
    rows_loaded     INTEGER,
    elapsed_seconds NUMERIC(8,2),
    error_message   TEXT,
    created_at      TIMESTAMPTZ DEFAULT now()
);

COMMENT ON TABLE raw.rainfall_raw IS 'Monthly district-wise rainfall from data.gov.in';
COMMENT ON TABLE raw.crop_yield_raw IS 'Crop production statistics from data.gov.in';
COMMENT ON TABLE raw.electricity_raw IS 'Monthly electricity consumption from TNEB open data';
