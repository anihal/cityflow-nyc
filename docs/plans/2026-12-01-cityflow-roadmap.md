# CityFlow NYC Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build the CityFlow batch + streaming pipeline, the three analyses (forecast, anomalies, congestion pricing), and the Streamlit dashboard described in the proposal.

**Architecture:** Heavy PySpark batch jobs run on the NYU Dataproc cluster (project `hpc-dataproc-19b8`, zone `us-central1-f`) and write raw / clean / agg Parquet layers to HDFS or GCS. Kafka, PostgreSQL, Airflow, Streamlit and the streaming job run in local Docker; small aggregates are copied down to PostgreSQL. Airflow schedules downloads and Dataproc job submissions. A replay producer pushes historical trips into Kafka; Spark Structured Streaming computes 15-minute zone demand and anomaly flags. Both paths write to PostgreSQL, which feeds Streamlit. Everything runs in Docker Compose.

**Tech Stack:** Python 3.11+ (3.12 locally), PySpark 3.5 API (Dataproc), Google Cloud Dataproc + HDFS/GCS (MLlib, Structured Streaming), Apache Kafka (KRaft), PostgreSQL 16, Apache Airflow 2.10, Streamlit, Docker Compose, pytest, uv.

**Spec:** `docs/proposal/BigData_CityFlow_Proposal.pdf`

## Global Constraints

- Python `>=3.11,<3.13`. Code that runs on Dataproc must run on Python 3.11 and Spark 3.5 (no Spark 4-only APIs). Local Spark tests need Java 17.
- Spark jobs take every lake path from `get_settings().lake(...)` (`CITYFLOW_LAKE_URI`: local path, `hdfs:///...` or `gs://...`). Never `os.path` or `pathlib` on lake paths inside Spark jobs.
- Each Spark job has a `main(argv: list[str] | None = None)` entry point so `spark-submit` and `gcloud dataproc jobs submit pyspark` both run it.
- Import shared values from `cityflow.config` (`get_settings()`, `TRIPS_TOPIC`, `MTA_RT_TOPIC`, `TLC_SERVICES`, `CONGESTION_PRICING_START`). Do not hard-code them.
- Demo data range: 2024-01 to 2025-06 (proposal: "roughly 2024 to 2025"). Code takes the range as arguments.
- Zones: 263 TLC taxi zones, `LocationID` 1–263. IDs 264/265 ("Unknown"/"Outside NYC") are dropped in the clean layer.
- Stream window: 15 minutes. Anomaly rule: more than 3 standard deviations from the zone × hour-of-week mean.
- Forecast: horizons 1, 2, 3 hours. Model: Spark MLlib GBT. Baseline: same hour last week. Metrics: MAE and MAPE on a held-out time period.
- Congestion pricing: difference-in-differences, inside vs outside the toll zone (Manhattan below 60th St), before vs after `CONGESTION_PRICING_START`.
- Never commit data. `data/` is git-ignored.
- Tests that need the network use `@pytest.mark.network`; tests that need Spark use `@pytest.mark.spark`; tests that need the Docker stack use `@pytest.mark.integration`.

## Review Focus

1. TLC schema drift between services and years (`tpep_` vs `lpep_` vs FHV column names, `cbd_congestion_fee` only from 2025) → the cleaner maps every service to one schema and fills missing fee columns with 0. Test: `test_clean_handles_missing_cbd_fee` (Task 1.5).
2. Records with a pickup outside the file's month, negative duration, or zone 264/265 → dropped, and counted in the pipeline stats. Test: `test_clean_drops_bad_rows` (Task 1.5).
3. Rerun of a download or a DB write → idempotent: download skips existing files, writes use upsert. Tests: `test_download_skips_existing` (Task 1.2), `test_upsert_is_idempotent` (Task 1.3).
4. Replay of trips that are out of time order → producer sorts by pickup time before it sends. Test: `test_schedule_sorts_input` (Task 1.4).
5. Late events in the stream → watermark of 30 minutes; later events are counted as late, not silently lost. Test lands in Task 2.3.

---

## Sprint plan

| Sprint | Proposal week | Theme | Exit criteria |
|--------|---------------|-------|---------------|
| 0 | — | Repo bootstrap | Package installs, `pytest` passes, pushed to GitHub. **Done.** |
| 1 | Week 1 | Foundation: Docker stack, ingestion, DB schema, Kafka replay, Spark cleaning, Dataproc runner | `docker compose up` starts all services; one month of each source downloads; clean Parquet for one month; replay sends events to Kafka |
| 2 | Week 2 | Batch + streaming pipelines | Zone-hour aggregates joined with weather and subway; Airflow DAG runs end to end; streaming job writes 15-min demand to Postgres |
| 3 | Week 3 | Analytics | GBT forecast vs baseline (MAE/MAPE); anomaly flags on stream; DiD congestion pricing results in Postgres |
| 4 | Week 4 | Dashboard, report, slides | Streamlit pages for all outputs; pipeline stats; final report and slides |
| Stretch | — | MTA GTFS-RT live feed, 311 signal, repositioning suggestions | Optional |

Sprint 1 is detailed below. Sprints 2–4 list their tasks; each gets detailed steps at the start of that sprint, from the interfaces Sprint 1 actually shipped.

---

## Sprint 1 — Foundation

Tasks 1.1–1.5 are independent and run in parallel. Each one runs on its own branch. Task 1.6 starts after the user refreshes `gcloud auth login`.

### Shared contracts (all Sprint 1 tasks)

**Data lake paths** (relative to `Settings.data_dir`):

| Data | Path |
|------|------|
| TLC raw | `raw/tlc/{service}/{prefix}_{YYYY}-{MM}.parquet` (TLC's own file names) |
| Zone lookup | `raw/zones/taxi_zone_lookup.csv`, shapefile `raw/zones/taxi_zones.zip` |
| MTA ridership | `raw/mta_ridership/{YYYY}-{MM}.csv` |
| Weather | `raw/weather/central_park_{YYYY}.csv` |
| Clean trips | `clean/trips/` partitioned by `service`, `year`, `month` |

**Clean trip schema:**

| Column | Type | Notes |
|--------|------|-------|
| service | string | `yellow`, `green`, `fhv`, `fhvhv` |
| pickup_ts, dropoff_ts | timestamp | |
| pu_zone, do_zone | int | 1–263 |
| trip_miles | double | null for `fhv` |
| duration_min | double | |
| fare | double | null for `fhv` |
| tolls | double | null for `fhv` |
| cbd_fee | double | 0 when the column is absent |
| year, month | int | from `pickup_ts` |

**Kafka trip event** (topic `TRIPS_TOPIC`, key = `str(pu_zone)`, value = JSON):

```json
{"event_id": "yellow-2024-01-000123", "service": "yellow",
 "pickup_ts": "2024-01-01T00:03:11", "dropoff_ts": "2024-01-01T00:15:40",
 "pu_zone": 161, "do_zone": 237, "trip_miles": 2.1, "fare": 14.2,
 "emitted_at": "2026-12-01T18:30:00.123Z"}
```

**PostgreSQL:** schema lives in `src/cityflow/db/schema.sql`. Docker mounts it into `/docker-entrypoint-initdb.d/`.

### Task 1.1: Docker Compose stack

**Files:**
- Create: `docker-compose.yml`, `docker/spark/Dockerfile`, `docker/airflow/Dockerfile`, `docker/dashboard/Dockerfile`, `dashboard/app.py` (placeholder page), `dags/.gitkeep`, `Makefile`
- Modify: `README.md` (add "Run the stack" section)

**Interfaces:**
- Consumes: `.env.example` variables; `src/cityflow/db/schema.sql` (path only — Task 1.3 writes it).
- Produces: services `kafka` (host port 9092, internal `kafka:29092`), `kafka-init` (creates `cityflow.trips.replay` and `cityflow.mta.realtime`, 6 partitions), `postgres` (5432), `spark` (one container, `local[*]`, runs the streaming job and local dev jobs; batch jobs at scale go to Dataproc), `airflow` (UI 8081, standalone mode, own metadata DB `airflow` in the same Postgres), `dashboard` (8501). Repo root mounts at `/opt/cityflow`; `./data` mounts at `/opt/cityflow/data`. Makefile targets: `up`, `down`, `logs`, `test`, `ps`.

- [ ] **Step 1:** Pick current image tags and check that they exist on Docker Hub: `apache/kafka`, `postgres:16`, `apache/spark` (3.5.x, python3, Java 17), `apache/airflow:2.10.x-python3.12`.
- [ ] **Step 2:** Write the compose file and Dockerfiles. Spark and Airflow images install the package with `pip install -e /opt/cityflow`.
- [ ] **Step 3:** Verify: `docker compose config --quiet` exits 0. If the Docker daemon runs, also `docker compose up -d` and `docker compose ps` shows every service healthy.
- [ ] **Step 4:** Commit: `feat: docker compose stack for kafka, spark, postgres, airflow, dashboard`.

### Task 1.2: Data ingestion

**Files:**
- Create: `src/cityflow/ingest/__init__.py`, `tlc.py`, `zones.py`, `mta.py`, `weather.py`, `common.py`, `__main__.py`
- Test: `tests/ingest/test_tlc.py`, `test_mta.py`, `test_weather.py`, `test_common.py`

**Interfaces:**
- Consumes: `get_settings()`, `TLC_SERVICES`.
- Produces:
  - `common.download_file(url: str, dest: Path, *, session=None) -> Path` — skips when `dest` exists; writes `dest.with_suffix(dest.suffix + ".part")` then renames.
  - `tlc.tlc_url(service: str, year: int, month: int) -> str` — `https://d37ci6vzurychx.cloudfront.net/trip-data/{prefix}_{YYYY}-{MM}.parquet`
  - `tlc.download_tlc(service: str, year: int, month: int, raw_dir: Path) -> Path`
  - `zones.download_zones(raw_dir: Path) -> list[Path]` — lookup CSV and shapefile zip from `https://d37ci6vzurychx.cloudfront.net/misc/`
  - `mta.download_ridership(year: int, month: int, raw_dir: Path) -> Path` — Socrata API on data.ny.gov, paged with `$limit`/`$offset`; confirm the dataset IDs for 2024 and 2025 hourly ridership.
  - `weather.download_weather(year: int, raw_dir: Path) -> Path` — hourly Central Park (station `USW00094728`) from NOAA NCEI. Fallback, documented in the module docstring: Open-Meteo archive API at lat 40.7789, lon -73.9692.
  - `month_range(start: str, end: str) -> list[tuple[int, int]]` in `common.py` — `"2024-11", "2025-02"` → `[(2024,11),(2024,12),(2025,1),(2025,2)]`.
  - CLI: `python -m cityflow.ingest --sources tlc,zones,mta,weather --services yellow,green,fhvhv --start 2024-01 --end 2025-06`

- [ ] **Step 1:** Write failing tests: `test_tlc_url_yellow` (exact URL for `("yellow", 2024, 1)`), `test_tlc_url_rejects_unknown_service` (raises `ValueError`), `test_month_range_crosses_year`, `test_download_skips_existing` (mock session, file exists → no request), `test_download_writes_part_then_renames`, `test_mta_pages_until_empty` (mock responses), `test_weather_parses_hourly` (fixture CSV/JSON → columns `ts, temp_c, precip_mm, snow_mm`).
- [ ] **Step 2:** Run `pytest tests/ingest -v` — expect FAIL.
- [ ] **Step 3:** Implement the modules above.
- [ ] **Step 4:** Run `pytest tests/ingest -v` — expect PASS. Then smoke test one real month: `python -m cityflow.ingest --sources tlc,zones --services green --start 2024-01 --end 2024-01` (green is the smallest file).
- [ ] **Step 5:** Commit: `feat: downloaders for TLC, zones, MTA ridership, weather`.

### Task 1.3: PostgreSQL schema and writer

**Files:**
- Create: `src/cityflow/db/__init__.py`, `schema.sql`, `writer.py`
- Test: `tests/db/test_writer.py`, `tests/db/test_schema.py`

**Interfaces:**
- Consumes: `get_settings().postgres_dsn`.
- Produces:
  - `db.connect(dsn: str | None = None) -> psycopg.Connection`
  - `writer.build_upsert_sql(table: str, columns: list[str], key_cols: list[str]) -> str` — `INSERT ... ON CONFLICT (keys) DO UPDATE SET` non-key columns.
  - `writer.upsert_rows(conn, table: str, rows: list[dict], key_cols: list[str]) -> int`
  - Tables (primary keys in brackets): `zones` [zone_id] (borough, zone, service_zone, in_cbd bool); `zone_hour_demand` [zone_id, hour_ts, service] (pickups, dropoffs, avg_duration_min, avg_fare, cbd_fee_total); `weather_hourly` [hour_ts]; `subway_hourly_zone` [zone_id, hour_ts] (entries); `stream_zone_15min` [zone_id, window_start] (pickups, avg_duration_min, is_late bool, updated_at); `demand_baseline` [zone_id, hour_of_week] (mean_pickups, std_pickups, mean_duration, std_duration); `anomalies` [zone_id, window_start, metric] (value, expected, z_score); `forecasts` [zone_id, target_hour, horizon_h, model] (predicted, actual); `forecast_metrics` [model, horizon_h, eval_start] (mae, mape); `congestion_did` [metric] (estimate, std_error, pre_in, pre_out, post_in, post_out); `pipeline_runs` [run_id] (job, started_at, finished_at, records_in, records_out, records_dropped, late_records, status).
  - Index on `zone_hour_demand (hour_ts)` and `stream_zone_15min (window_start)`.

- [ ] **Step 1:** Write failing tests: `test_build_upsert_sql` (exact SQL for a 3-column table with a 2-column key), `test_build_upsert_sql_rejects_bad_identifier` (`"zones; drop"` → `ValueError`), `test_schema_has_all_tables` (parse `schema.sql`, every table above present), `test_upsert_is_idempotent` (`@pytest.mark.integration`: write the same rows twice → row count unchanged).
- [ ] **Step 2:** Run `pytest tests/db -v` — expect FAIL.
- [ ] **Step 3:** Implement. Use `psycopg.sql.Identifier` for identifiers.
- [ ] **Step 4:** Run `pytest tests/db -v` — expect PASS (integration test deselected by default).
- [ ] **Step 5:** Commit: `feat: postgres schema and upsert writer`.

### Task 1.4: Kafka replay producer

**Files:**
- Create: `src/cityflow/streaming/__init__.py`, `events.py`, `replay.py`
- Test: `tests/streaming/test_events.py`, `tests/streaming/test_replay.py`

**Interfaces:**
- Consumes: `TRIPS_TOPIC`, `get_settings().kafka_bootstrap`, raw TLC Parquet files.
- Produces:
  - `events.trip_to_event(row: dict, service: str, seq: int, year: int, month: int) -> dict | None` — returns the event JSON shape above; `None` when a zone is missing or outside 1–263. Maps raw TLC column names for all four services.
  - `replay.replay_schedule(pickup_times: list[datetime], speedup: float) -> list[float]` — sorts, returns seconds to wait before each event (first = 0.0). `speedup=60` → one trip-hour in one minute.
  - `replay.run_replay(path: Path, service: str, speedup: float, limit: int | None, producer) -> int` — reads the Parquet in batches with pyarrow, sends events, returns count sent.
  - CLI: `python -m cityflow.streaming.replay --file data/raw/tlc/yellow/yellow_tripdata_2024-01.parquet --service yellow --speedup 60 --limit 100000`

- [ ] **Step 1:** Write failing tests: `test_trip_to_event_yellow`, `test_trip_to_event_fhvhv` (uses `PULocationID`, `base_passenger_fare`), `test_trip_to_event_drops_zone_264`, `test_schedule_speedup` (pickups 0s, 60s, 120s at speedup 60 → `[0.0, 1.0, 1.0]`), `test_schedule_sorts_input`, `test_run_replay_sends_all` (tiny Parquet in `tmp_path`, fake producer records calls, `speedup=float("inf")` means no waiting).
- [ ] **Step 2:** Run `pytest tests/streaming -v` — expect FAIL.
- [ ] **Step 3:** Implement. Use `kafka-python-ng` `KafkaProducer` only in the CLI path so tests use the fake.
- [ ] **Step 4:** Run `pytest tests/streaming -v` — expect PASS.
- [ ] **Step 5:** Commit: `feat: kafka trip replay producer`.

### Task 1.5: Spark cleaning job (raw → clean)

**Files:**
- Create: `src/cityflow/batch/__init__.py`, `spark.py`, `clean_trips.py`
- Test: `tests/batch/conftest.py` (session-scoped local `spark` fixture), `tests/batch/test_clean_trips.py`

**Interfaces:**
- Consumes: raw TLC Parquet paths; `get_settings()`.
- Produces:
  - `spark.get_spark(app_name: str, master: str | None = None) -> SparkSession` — `local[*]` when `master` is None and `SPARK_MASTER` is unset.
  - `clean_trips.normalize(df: DataFrame, service: str) -> DataFrame` — maps raw columns to the clean trip schema.
  - `clean_trips.apply_rules(df: DataFrame, year: int, month: int) -> DataFrame` — drops: null or out-of-range zones, `duration_min <= 0` or `> 240`, `trip_miles < 0` or `> 200`, `fare < 0`, pickup outside (year, month).
  - `clean_trips.clean_month(spark, service: str, year: int, month: int, settings) -> dict` — reads `settings.lake("raw", "tlc", service, file)`, writes `settings.lake("clean", "trips")` (dynamic partition overwrite) and returns `{"records_in": int, "records_out": int, "records_dropped": int}`.
  - CLI: `python -m cityflow.batch.clean_trips --service yellow --year 2024 --month 1`

- [ ] **Step 1:** Write failing tests (all `@pytest.mark.spark`): `test_normalize_yellow_columns`, `test_normalize_fhv_nulls_fare`, `test_clean_handles_missing_cbd_fee` (2024 yellow row → `cbd_fee == 0.0`), `test_clean_drops_bad_rows` (one row per rule + one good row → only the good row stays), `test_clean_month_counts` (`records_in == records_out + records_dropped`).
- [ ] **Step 2:** Run `pytest -m spark tests/batch -v` — expect FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `pytest -m spark tests/batch -v` — expect PASS. If Java 17/21 is missing, report it; do not install it.
- [ ] **Step 5:** Commit: `feat: spark job to clean TLC trips into the clean layer`.

### Task 1.6: Dataproc runner (after gcloud login)

**Files:**
- Create: `scripts/dataproc/submit.sh`, `scripts/dataproc/stage_raw.sh`, `docs/dataproc.md`
- Modify: `Makefile` (targets `package`, `submit JOB=... ARGS=...`)

**Interfaces:**
- Consumes: every Spark job's `main(argv)`; `CITYFLOW_LAKE_URI`.
- Produces: `make package` builds `dist/cityflow.zip` (the `cityflow` package for `--py-files`); `submit.sh <module> [args]` runs `gcloud dataproc jobs submit pyspark` (or `spark-submit` over the `nyu-dataproc-m` IAP SSH host if job submission is not allowed); `stage_raw.sh` downloads raw files on the master node and puts them in the lake.

- [ ] **Step 1:** Probe the cluster: name, region, image version (Spark and Python versions), HDFS home, GCS bucket access, permission to submit jobs. Record the facts in `docs/dataproc.md`.
- [ ] **Step 2:** Write the scripts from what the probe allows.
- [ ] **Step 3:** Verify: submit `cityflow.batch.clean_trips --service green --year 2024 --month 1` and read back the output row count.
- [ ] **Step 4:** Commit: `feat: dataproc packaging and job submission`.

---

## Sprint 2 — Batch and streaming pipelines (outline)

- **2.1 Zone-hour aggregates:** `batch/aggregate.py` → `agg/zone_hour/` and `zone_hour_demand` table. Pickups, dropoffs, avg duration, avg fare, CBD fee total.
- **2.2 Context joins:** weather to hour; MTA stations to taxi zones (spatial join of station lat/lon to the zone shapefile) → `subway_hourly_zone`; US federal holidays table.
- **2.3 Streaming job:** `streaming/zone_demand_stream.py` — read `TRIPS_TOPIC`, 15-min tumbling window on `pickup_ts`, 30-min watermark, `foreachBatch` upsert to `stream_zone_15min`, late-record counter to `pipeline_runs`.
- **2.4 Airflow DAGs:** `dags/cityflow_monthly.py` — ingest → clean → aggregate → load, per month, with retries; `pipeline_runs` row per task.
- **2.5 Pipeline stats:** records processed, processing time, completeness, late records → `pipeline_runs`.

## Sprint 3 — Analytics (outline)

- **3.1 Feature table:** lags (1h, 2h, 3h, same hour last week), hour, weekday, holiday, weather, subway entries.
- **3.2 Forecast:** `ml/forecast.py` — MLlib `GBTRegressor`, one model per horizon (1, 2, 3 h); time-based train/test split; baseline = same hour last week; MAE/MAPE → `forecast_metrics`, predictions → `forecasts`.
- **3.3 Anomaly baseline + flags:** `ml/anomaly.py` — mean/std per zone × hour-of-week → `demand_baseline`; streaming job flags windows with |z| > 3 → `anomalies`.
- **3.4 Congestion pricing DiD:** `analysis/congestion_did.py` — CBD zones (from `zones.in_cbd`) vs others, pre vs post `CONGESTION_PRICING_START`; trips, travel time, fares, subway entries; regression with zone and week fixed effects → `congestion_did`.
- **3.5 Weather and holiday effects:** compare demand and travel time on rain/snow/holiday hours vs matched normal hours.

## Sprint 4 — Dashboard and delivery (outline)

- **4.1 Streamlit pages:** demand heat map (zone choropleth), trends by hour/day/season, congestion pricing, weather effects, forecast vs actual, live stream + anomalies, pipeline stats.
- **4.2 Demo script:** `make demo` — start stack, load sample month, start replay, open dashboard.
- **4.3 Report and slides:** findings and recommendations written for a city agency decision-maker.
