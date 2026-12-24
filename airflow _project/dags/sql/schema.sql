-- Idempotent: safe to run at the start of every ingest run.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;

-- One row per city per hour, exactly as returned by the API (after parsing).
CREATE TABLE IF NOT EXISTS raw.weather_hourly (
    city              TEXT        NOT NULL,
    country           TEXT        NOT NULL,
    observed_at       TIMESTAMP   NOT NULL,   -- UTC
    temperature_c     NUMERIC(5,1),
    humidity_pct      SMALLINT,
    precipitation_mm  NUMERIC(6,1),
    wind_speed_kmh    NUMERIC(5,1),
    weather_code      SMALLINT,
    source            TEXT        NOT NULL,   -- 'api' or 'synthetic'
    dag_run_id        TEXT        NOT NULL,   -- lineage: which run loaded the row
    loaded_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city, observed_at)
);

-- One row per city per day, built by the weather_transform DAG.
CREATE TABLE IF NOT EXISTS analytics.daily_weather (
    city                   TEXT     NOT NULL,
    country                TEXT     NOT NULL,
    day                    DATE     NOT NULL,
    temp_min_c             NUMERIC(5,1),
    temp_max_c             NUMERIC(5,1),
    temp_avg_c             NUMERIC(5,1),
    humidity_avg_pct       NUMERIC(5,1),
    precipitation_mm       NUMERIC(6,1),
    wind_max_kmh           NUMERIC(5,1),
    dominant_weather_code  SMALLINT,
    hours_observed         SMALLINT NOT NULL,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city, day)
);

-- Extreme-weather days detected by weather_transform.
CREATE TABLE IF NOT EXISTS analytics.weather_alerts (
    city        TEXT        NOT NULL,
    day         DATE        NOT NULL,
    reasons     TEXT        NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (city, day)
);
