-- CityFlow PostgreSQL schema. Idempotent: safe to run again.
-- Docker runs it at init; writers use upsert on the primary keys.

CREATE TABLE IF NOT EXISTS zones (
    zone_id       integer NOT NULL,
    borough       text,
    zone          text,
    service_zone  text,
    in_cbd        boolean NOT NULL DEFAULT false,
    PRIMARY KEY (zone_id)
);

CREATE TABLE IF NOT EXISTS zone_hour_demand (
    zone_id           integer NOT NULL,
    hour_ts           timestamptz NOT NULL,
    service           text NOT NULL,
    pickups           integer NOT NULL DEFAULT 0,
    dropoffs          integer NOT NULL DEFAULT 0,
    avg_duration_min  double precision,
    avg_fare          double precision,
    cbd_fee_total     double precision NOT NULL DEFAULT 0,
    PRIMARY KEY (zone_id, hour_ts, service)
);

CREATE INDEX IF NOT EXISTS zone_hour_demand_hour_ts_idx ON zone_hour_demand (hour_ts);

CREATE TABLE IF NOT EXISTS weather_hourly (
    hour_ts    timestamptz NOT NULL,
    temp_c     double precision,
    precip_mm  double precision,
    snow_mm    double precision,
    PRIMARY KEY (hour_ts)
);

CREATE TABLE IF NOT EXISTS subway_hourly_zone (
    zone_id  integer NOT NULL,
    hour_ts  timestamptz NOT NULL,
    entries  integer NOT NULL DEFAULT 0,
    PRIMARY KEY (zone_id, hour_ts)
);

CREATE TABLE IF NOT EXISTS stream_zone_15min (
    zone_id           integer NOT NULL,
    window_start      timestamptz NOT NULL,
    pickups           integer NOT NULL DEFAULT 0,
    avg_duration_min  double precision,
    is_late           boolean NOT NULL DEFAULT false,
    updated_at        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (zone_id, window_start)
);

CREATE INDEX IF NOT EXISTS stream_zone_15min_window_start_idx ON stream_zone_15min (window_start);

-- hour_of_week: 0..167, Monday 00:00 = 0.
CREATE TABLE IF NOT EXISTS demand_baseline (
    zone_id        integer NOT NULL,
    hour_of_week   integer NOT NULL,
    mean_pickups   double precision,
    std_pickups    double precision,
    mean_duration  double precision,
    std_duration   double precision,
    PRIMARY KEY (zone_id, hour_of_week)
);

CREATE TABLE IF NOT EXISTS anomalies (
    zone_id       integer NOT NULL,
    window_start  timestamptz NOT NULL,
    metric        text NOT NULL,
    value         double precision,
    expected      double precision,
    z_score       double precision,
    PRIMARY KEY (zone_id, window_start, metric)
);

CREATE TABLE IF NOT EXISTS forecasts (
    zone_id      integer NOT NULL,
    target_hour  timestamptz NOT NULL,
    horizon_h    integer NOT NULL,
    model        text NOT NULL,
    predicted    double precision,
    actual       double precision,
    PRIMARY KEY (zone_id, target_hour, horizon_h, model)
);

CREATE TABLE IF NOT EXISTS forecast_metrics (
    model       text NOT NULL,
    horizon_h   integer NOT NULL,
    eval_start  timestamptz NOT NULL,
    mae         double precision,
    mape        double precision,
    PRIMARY KEY (model, horizon_h, eval_start)
);

CREATE TABLE IF NOT EXISTS congestion_did (
    metric     text NOT NULL,
    estimate   double precision,
    std_error  double precision,
    pre_in     double precision,
    pre_out    double precision,
    post_in    double precision,
    post_out   double precision,
    PRIMARY KEY (metric)
);

-- factor: rain, snow or holiday. metric: log_pickups or avg_duration_min. n: zone-hours used.
CREATE TABLE IF NOT EXISTS weather_effects (
    factor     text NOT NULL,
    metric     text NOT NULL,
    estimate   double precision,
    std_error  double precision,
    n          bigint,
    PRIMARY KEY (factor, metric)
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id           text NOT NULL,
    job              text NOT NULL,
    started_at       timestamptz NOT NULL,
    finished_at      timestamptz,
    records_in       bigint,
    records_out      bigint,
    records_dropped  bigint,
    late_records     bigint,
    status           text NOT NULL,
    PRIMARY KEY (run_id)
);
