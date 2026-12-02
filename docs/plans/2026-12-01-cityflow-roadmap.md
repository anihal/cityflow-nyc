# CityFlow NYC Implementation Plan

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
- [ ] **Step 3:** Implement. Use `kafka-python` `KafkaProducer` only in the CLI path so tests use the fake.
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

## Sprint 2 — Batch and streaming pipelines

Tasks 2.1–2.4 run in parallel, each on its own branch. Sprint 1 code is on `main`.

### Shared contracts (all Sprint 2 tasks)

**Run stats (Task 2.5, already built):** `cityflow.runs` — `RunStats(job=...)`, `.finish(status)`, `.as_row()`, `write_run(spark, settings.lake("_runs"), stats)`. Every batch job writes one run row. Jobs on Dataproc write JSON to the lake; the loader (Task 2.1) copies `_runs` into `pipeline_runs`.

**Spark fixtures:** `tests/conftest.py` gives `spark` (local[2], UTC) and `hadoop_fs` (skips on Java 24+). Run Spark tests with `make test-spark` (Java 17).

**Time zone:** TLC, MTA and weather timestamps are New York wall-clock times. Spark sessions run in UTC and keep wall-clock values unchanged. `hour_ts` in every table is New York wall-clock time truncated to the hour, stored as `timestamptz` at UTC offset 0. Write this in a code comment where you build `hour_ts`.

**New lake paths:**

| Data | Path | Written by |
|------|------|-----------|
| Zone-hour demand | `agg/zone_hour/` partitioned by `service`, `year`, `month` | 2.1 |
| Weather by hour | `agg/weather_hourly/` | 2.2 |
| Subway entries by zone-hour | `agg/subway_zone_hour/` partitioned by `year`, `month` | 2.2 |
| Zone reference | `ref/zones/` (zone_id, borough, zone, service_zone, in_cbd) | 2.2 |
| Station → zone map | `ref/station_zone/` (station_complex_id, zone_id) | 2.2 |
| Holidays | `ref/holidays/` (date, name) | 2.2 |
| Run stats | `_runs/<run_id>/` | every batch job |
| Raw MTA / weather in the lake | `raw/mta_ridership/{YYYY}-{MM}.csv`, `raw/weather/central_park_{YYYY}.csv` | 2.4 staging |

**Columns:** each `agg/` and `ref/` dataset has exactly the columns of its PostgreSQL table in `src/cityflow/db/schema.sql` (plus partition columns). `zone_hour_demand`: zone_id, hour_ts, service, pickups, dropoffs, avg_duration_min, avg_fare, cbd_fee_total.

**Dataproc → PostgreSQL:** the cluster cannot reach local PostgreSQL. `scripts/dataproc/pull.sh <lake subpath>` copies an `agg/`, `ref/` or `_runs/` folder from HDFS to `data/<lake subpath>` locally. `python -m cityflow.db.load <dataset>` upserts the local Parquet/JSON into PostgreSQL.

### Task 2.1: Zone-hour aggregates + lake-to-Postgres loader

**Files:** Create `src/cityflow/batch/aggregate.py`, `src/cityflow/db/load.py`, `scripts/dataproc/pull.sh`. Test `tests/batch/test_aggregate.py`, `tests/db/test_load.py`.

**Interfaces:**
- `aggregate.zone_hour(clean: DataFrame) -> DataFrame` — one row per (zone_id, hour_ts, service). `pickups` counts by `pu_zone` + pickup hour; `dropoffs` counts by `do_zone` + dropoff hour (full outer join of the two). `avg_duration_min`, `avg_fare`, `cbd_fee_total` come from pickups.
- `aggregate.aggregate_month(spark, service, year, month, settings) -> RunStats` — reads that partition of `clean/trips`, writes `agg/zone_hour` (dynamic partition overwrite), writes run stats. `main(argv)` CLI: `--service --year --month`.
- `load.DATASETS: dict[str, LoadSpec]` — maps `zone_hour`, `weather_hourly`, `subway_zone_hour`, `zones`, `runs` to (local path, table, key columns, file format).
- `load.load_dataset(conn, name: str, data_dir: Path, batch_size: int = 50_000) -> int` — reads with pyarrow (JSON for runs), upserts in batches with `cityflow.db.writer.upsert_rows`, returns rows written. CLI: `python -m cityflow.db.load zone_hour [--data-dir data]`.
- `pull.sh <subpath>` — on the master, `hdfs dfs -get` into a temp dir, tar, `gcloud compute scp` back, unpack into `data/<subpath>`. Use `scripts/dataproc/env.sh`.

**Tests:** `test_zone_hour_counts_pickups_and_dropoffs` (3 trips, 2 zones → exact counts), `test_zone_hour_dropoff_only_zone` (zone with only dropoffs has pickups 0), `test_zone_hour_truncates_to_hour`, `test_aggregate_month_writes_partition` (uses `hadoop_fs`), `test_load_dataset_batches` (fake conn records upserts, 5 rows with batch_size 2 → 3 calls), `test_load_unknown_dataset_raises`.

**Verify on Dataproc:** `make submit JOB=cityflow.batch.aggregate ARGS="--service green --year 2024 --month 1"` and report the row count; `scripts/dataproc/pull.sh agg/zone_hour` and report the local file size.

### Task 2.2: Context joins (weather, subway, zones, holidays)

**Files:** Create `src/cityflow/context/__init__.py`, `zones.py`, `holidays.py`, `weather.py`, `subway.py`. Test `tests/context/`.

**Interfaces:**
- `zones.cbd_zone_ids(zones_shp_zip: Path, cbd_geojson: Path | None = None) -> set[int]` — taxi zones inside the Manhattan Congestion Relief Zone (Manhattan south of and including 60th St, excluding FDR Drive, West Side Highway and the Battery Park underpass). Use the MTA "Central Business District Geofence" dataset from data.ny.gov when it exists (find its ID); otherwise zone centroids south of 60th St in Manhattan. A zone counts as inside when more than 50% of its area is inside. Runs locally with geopandas (dashboard extra).
- `zones.build_zone_ref(lookup_csv: Path, zones_shp_zip: Path, out: Path) -> Path` — writes `ref/zones` Parquet with `in_cbd`. Drop zone IDs 264/265.
- `subway.station_zone_map(ridership_csv: Path, zones_shp_zip: Path) -> pandas.DataFrame` — station lat/lon → zone_id by point-in-polygon (EPSG:4326 → shapefile CRS). Stations outside every zone get the nearest zone.
- `subway.subway_zone_hour(spark, ridership: DataFrame, station_zone: DataFrame) -> DataFrame` — sums `ridership` per (zone_id, hour_ts). Spark, runs on Dataproc.
- `weather.weather_hourly(spark, raw: DataFrame) -> DataFrame` — one row per hour with columns `hour_ts, temp_c, precip_mm, snow_mm`; duplicate hours averaged (temp) or summed (precip, snow).
- `holidays.holiday_table(years: list[int]) -> pandas.DataFrame` — US federal holidays (pure Python, no new dependency) with `date, name`.
- CLI: `python -m cityflow.context.build_ref` (local: zones, station map, holidays → `data/ref/`) and `python -m cityflow.context.join_context --year --month` (Spark on Dataproc: weather + subway → `agg/`). Both write run stats.

**Tests:** `test_cbd_zones_include_times_sq_and_exclude_harlem` (zone 230 Times Sq/Theatre District in, zone 74 East Harlem North out — use the real shapefile, `@pytest.mark.network`), `test_holidays_2025_has_thanksgiving` (`2025-11-27`), `test_weather_hourly_dedupes`, `test_subway_zone_hour_sums`, `test_station_zone_map_point_in_polygon` (synthetic square polygons).

### Task 2.3: Streaming zone demand job

**Files:** Create `src/cityflow/streaming/zone_demand_stream.py`. Test `tests/streaming/test_zone_demand_stream.py`.

**Interfaces:**
- `EVENT_SCHEMA: StructType` — the Kafka trip event JSON (Sprint 1 contract).
- `parse_events(raw: DataFrame) -> DataFrame` — Kafka `value` bytes → columns of `EVENT_SCHEMA`, `pickup_ts`/`dropoff_ts` as timestamps.
- `zone_windows(events: DataFrame) -> DataFrame` — `withWatermark("pickup_ts", "30 minutes")`, 15-minute tumbling window, group by `pu_zone`; columns `zone_id, window_start, pickups, avg_duration_min`.
- `write_batch(batch_df, batch_id, dsn) -> None` — `foreachBatch` sink: upsert to `stream_zone_15min` with `updated_at = now()`; record batch stats (records, late rows) in `pipeline_runs` with job `zone_demand_stream`.
- `main(argv)` — `--bootstrap`, `--topic`, `--checkpoint` (default `data/checkpoints/zone_demand`), `--trigger-seconds` (default 10). Uses `get_settings()` defaults. Runs in the Docker `spark` container with the Kafka connector.
- Late records: events older than the watermark are dropped by Spark; count them with the streaming query progress metric `numRowsDroppedByWatermark` and store them as `late_records`.

**Tests (all `@pytest.mark.spark`, batch DataFrames — no Kafka):** `test_parse_events_roundtrip` (JSON bytes → typed row), `test_zone_windows_15min` (pickups at 00:01, 00:14, 00:16 in zone 161 → windows 00:00 count 2 and 00:15 count 1), `test_zone_windows_groups_by_zone`, `test_write_batch_upserts` (fake upsert function injected; check rows and keys). Integration test (`@pytest.mark.integration`): replay 1,000 green events into Docker Kafka, run the query with `availableNow` trigger, assert rows in `stream_zone_15min`.

### Task 2.4: Airflow DAG and full-range staging

**Files:** Create `dags/cityflow_monthly.py`, `src/cityflow/orchestration.py`, `scripts/dataproc/stage_local.sh`. Modify `docker/airflow/Dockerfile` (install Google Cloud CLI), `docker-compose.yml` (mount `~/.config/gcloud` read-only into `airflow`). Test `tests/test_orchestration.py`.

**Interfaces:**
- `orchestration.month_steps(service: str, year: int, month: int) -> list[Step]` where `Step = (task_id: str, command: list[str])`. Order: `stage_<service>` (stage_raw.sh), `clean_<service>` (submit clean_trips), `aggregate_<service>` (submit aggregate), then once per month `stage_context` (stage_local.sh MTA + weather), `join_context`, `pull_agg`, `load_postgres`.
- DAG `cityflow_monthly`: `schedule="@monthly"`, `start_date=2024-01-01`, `end_date=2025-06-30`, `catchup=True`, `max_active_runs=1`, retries 2 with 5-minute delay. One BashOperator per step for services `yellow`, `green`, `fhvhv` (fhv only if time allows). The logical date gives year and month.
- `stage_local.sh <local path> <lake subpath>` — scp a local file to the master and `hdfs dfs -put -f` it.

**Tests:** `test_month_steps_order` (stage before clean before aggregate; load last), `test_month_steps_commands` (exact command for green 2024-01 clean step), `test_dag_file_has_no_top_level_io` (import the DAG module with Airflow stubbed out by `sys.modules` fakes, or skip when Airflow is not installed).

**Real run:** stage all of 2024-01..2025-06 raw TLC for `yellow`, `green`, `fhvhv` on Dataproc with `make stage`, then report `hdfs dfs -du -s -h` of `raw/tlc`. Keep within the 500 GB quota.

### Task 2.5: Pipeline stats

Done in `src/cityflow/runs.py` (shared module above). Sprint 4 dashboard reads `pipeline_runs`.

## Sprint 3 — Analytics

Three tasks run in parallel, each on its own branch. The Airflow DAG backfills 2024-01 → 2025-06 at the same time; each task verifies on the months already loaded, and the final full-range runs happen after the backfill.

### Shared contracts (all Sprint 3 tasks)

- **Demand:** total pickups across `yellow`, `green`, `fhvhv` per zone-hour, from `agg/zone_hour` (lake) or `zone_hour_demand` (Postgres).
- **Dense grid:** analyses use every zone 1–263 × every hour in range; a missing zone-hour has 0 pickups.
- **hour_of_week:** 0–167, Monday 00:00 = 0, from New York wall-clock `hour_ts` (see the Sprint 2 time-zone note).
- **Periods:** history 2024-01-01 → 2025-06-30. Forecast train `hour_ts < 2025-04-01`, test `2025-04-01 ≤ hour_ts < 2025-07-01` (`eval_start = 2025-04-01`). Congestion pricing post period starts `CONGESTION_PRICING_START` (2025-01-05).
- **Run stats:** every job records a `RunStats` row (`cityflow.runs`).
- **Schema changes:** only Task 3.C edits `src/cityflow/db/schema.sql`; only Task 3.C edits `pyproject.toml`.
- **Commits:** the user's git identity only; no attribution lines.

### Task 3.A: Feature table + demand forecast (Spark MLlib on Dataproc)

**Files:** `src/cityflow/ml/__init__.py`, `ml/features.py`, `ml/forecast.py`; tests `tests/ml/test_features.py`, `tests/ml/test_forecast.py`.

**Interfaces:**
- `features.dense_demand(spark, zone_hour: DataFrame, start: str, end: str) -> DataFrame` — (zone_id, hour_ts, pickups) on the dense grid.
- `features.build_features(demand, weather, subway, holidays) -> DataFrame` — per (zone_id, hour_ts): `pickups`, `lag_1h`, `lag_2h`, `lag_3h`, `lag_1w` (same hour last week), `hour`, `dow`, `hour_of_week`, `is_holiday`, `temp_c`, `precip_mm`, `snow_mm`, `subway_lag_1h`, and labels `y_h1`, `y_h2`, `y_h3` (pickups at t+1, t+2, t+3) and `base_h1..3` (pickups at t+h−168h). Window functions partitioned by zone, ordered by hour. Written to `agg/features/` partitioned by year, month.
- `forecast.train_and_evaluate(spark, features, horizon: int, eval_start: str, eval_end: str) -> (metrics: dict, predictions: DataFrame)` — `GBTRegressor` (features: lags, calendar, weather, subway, zone_id); metrics `mae`, `mape` (MAPE over rows with actual > 0) for models `gbt` and `baseline_last_week`.
- `forecast.main(argv)` — runs horizons 1, 2, 3; writes `agg/forecasts/` (zone_id, target_hour, horizon_h, model, predicted, actual) and `agg/forecast_metrics/`; the loader (`cityflow.db.load`) gains datasets `forecasts` and `forecast_metrics`.

**Tests:** `test_dense_demand_fills_zero`, `test_lags_and_labels` (known series → exact lag/label values), `test_last_week_baseline`, `test_mape_skips_zero_actuals`, `test_train_and_evaluate_small` (synthetic data; GBT beats baseline on a learnable pattern).

### Task 3.B: Anomaly baseline + stream flags

**Files:** `src/cityflow/ml/anomaly.py`; modify `src/cityflow/streaming/zone_demand_stream.py`; tests `tests/ml/test_anomaly.py`, additions to `tests/streaming/test_zone_demand_stream.py`.

**Interfaces:**
- `anomaly.window_counts(clean_trips: DataFrame) -> DataFrame` — 15-minute pickup counts and avg duration per zone from `clean/trips` (service `yellow`, the demo replay service), dense over zones × windows.
- `anomaly.baseline(counts: DataFrame) -> DataFrame` — per (zone_id, hour_of_week): `mean_pickups`, `std_pickups`, `mean_duration`, `std_duration` of 15-minute windows. Written to `agg/demand_baseline/`; loader dataset `demand_baseline`. `main(argv)` runs on Dataproc (`--start`, `--end`).
- `anomaly.score(windows: DataFrame, baseline: DataFrame, z: float = 3.0, min_expected: float = 1.0) -> DataFrame` — rows of `anomalies` (zone_id, window_start, metric, value, expected, z_score) where |z| > `z` and expected ≥ `min_expected`; std of 0 never divides.
- Stream: `write_batch` scores each micro-batch against the baseline (loaded from Postgres once per query and cached) and upserts `anomalies`. Spikes (z > 3) are flagged at once; drops (z < −3) only once the watermark has passed the window end, because open windows are still filling.

**Tests:** `test_baseline_mean_std`, `test_score_flags_spike`, `test_score_ignores_zero_std`, `test_drop_flagged_only_after_watermark`, stream test extended: a spike window lands in `anomalies`.

### Task 3.C: Congestion pricing DiD + weather/holiday effects

**Files:** `src/cityflow/analysis/__init__.py`, `analysis/panel.py`, `analysis/congestion_did.py`, `analysis/weather_effects.py`; modify `src/cityflow/db/schema.sql` (new table `weather_effects`), `pyproject.toml` (add `statsmodels`); tests `tests/analysis/`.

**Interfaces:**
- `panel.zone_day_panel(conn) -> pandas.DataFrame` — from Postgres: per (zone_id, date, service): trips, avg_duration_min, avg_fare, plus subway entries per (zone_id, date), `in_cbd`, `post` (date ≥ `CONGESTION_PRICING_START`). Small enough for pandas (~263 × 546 × 3 rows).
- `congestion_did.estimate(panel, metric: str, service: str | None) -> DidResult` — OLS `metric ~ in_cbd:post + C(zone_id) + C(week)` with standard errors clustered by zone; `DidResult` has estimate, std_error, pre_in, pre_out, post_in, post_out (group means). Metrics: `log_trips`, `avg_duration_min`, `avg_fare`, `log_subway_entries`, per service and all services. Writes `congestion_did` (metric names like `log_trips_fhvhv`).
- `weather_effects.estimate(conn) -> pandas.DataFrame` — `log(pickups+1) ~ rain + snow + holiday + C(zone_id):C(hour_of_week) + C(week)` on zone-hours (rain = precip_mm ≥ 0.5 and no snow; snow = snow_mm > 0); same for `avg_duration_min`. Table `weather_effects` (factor, metric, estimate, std_error, n) PK (factor, metric).
- CLI: `python -m cityflow.analysis.congestion_did`, `python -m cityflow.analysis.weather_effects` — local, read and write Postgres.

**Tests:** `test_did_recovers_known_effect` (synthetic panel with a planted +0.2 effect → estimate within ±0.02), `test_did_group_means`, `test_weather_effects_recovers_rain_effect` (synthetic), `test_panel_post_flag`.

## Sprint 4 — Dashboard and delivery

Three tasks run in parallel on branch `sprint-4` (built on `sprint-3`). The backfill finishes meanwhile; pages and figures must work on whatever months Postgres holds and show a hint for empty tables.

### Shared contracts (all Sprint 4 tasks)

- **Data access:** `cityflow.dashboard.db.query(sql, params) -> DataFrame` (no Streamlit). Pages use `dashboard/common.py`: `page(title, caption)`, `cached_query(sql, params_tuple)`, `require_rows(df, what)`.
- **Time:** stored `hour_ts` / `window_start` is New York wall-clock time at UTC offset 0. Show it with `cityflow.dashboard.db.wall_clock` (drop the zone, never convert).
- **Demand:** pickups summed over `yellow`, `green`, `fhvhv` unless a page offers a service filter.
- **Logic vs. UI:** data shaping and Plotly figures live in `src/cityflow/dashboard/*.py` as pure functions with tests; files under `dashboard/` only call Streamlit. Aggregate in SQL; never pull all of `zone_hour_demand` (5.6M+ rows) into pandas.
- **Page files (fixed names):** `dashboard/app.py` (Overview), `dashboard/pages/1_Demand_map.py`, `2_Trends.py`, `3_Congestion_pricing.py`, `4_Weather.py`, `5_Forecast.py`, `6_Live_stream.py`, `7_Pipeline.py`.
- **Ownership:** only 4.C edits `pyproject.toml`, `Makefile` and `README.md`. Only 4.A edits `dashboard/app.py`. Nobody edits `schema.sql` or `docker-compose.yml`.
- **Commits:** the user's git identity only; no attribution lines.

### Task 4.A: Overview, demand map, trends, pipeline pages

**Files:** `src/cityflow/dashboard/geo.py`, `src/cityflow/dashboard/demand.py`, `dashboard/app.py`, `dashboard/pages/1_Demand_map.py`, `2_Trends.py`, `7_Pipeline.py`; tests `tests/dashboard/test_geo.py`, `tests/dashboard/test_demand.py`.

**Interfaces:**
- `geo.zone_geojson(shp_zip: Path, out: Path, tolerance_m: float = 20) -> dict` — taxi zones as EPSG:4326 GeoJSON, simplified, feature id = `zone_id`; cached at `out` (`data/ref/zones/zones.geojson`).
- `demand.py` — SQL builders and shapers: zone totals for a date range and service set, hour-of-day × day-of-week profile, daily series, monthly totals by service, CBD vs. non-CBD daily series; Plotly figures (choropleth, heat map, lines).
- Overview: KPI tiles (trips loaded, months covered, zones, last pipeline run) and links to pages. Pipeline page: `pipeline_runs` table, records in/out/dropped by job and month, failed runs.

**Tests:** `test_zone_geojson_ids_and_crs`, SQL builder tests (date range and services land in params, not string-formatted), shaping tests on small frames.

### Task 4.B: Congestion pricing, weather, forecast, live stream pages

**Files:** `src/cityflow/dashboard/analytics.py`, `dashboard/pages/3_Congestion_pricing.py`, `4_Weather.py`, `5_Forecast.py`, `6_Live_stream.py`; tests `tests/dashboard/test_analytics.py`.

**Interfaces:**
- `did_table(df)` — `congestion_did` rows → effect, 95% CI, and percent effect `exp(b) − 1` for `log_*` metrics; plus CBD vs. non-CBD weekly trend figure with the 2025-01-05 line.
- `weather_table(df)` — same for `weather_effects`.
- Forecast: metrics by model × horizon with GBT improvement over baseline; predicted vs. actual for a chosen zone and week.
- Live stream: latest `stream_zone_15min` windows and `anomalies`, auto-refresh with `st.fragment(run_every=...)`.

**Tests:** percent-effect and CI math, metric pivot and improvement, empty-input handling.

### Task 4.C: `make demo` and report figures

**Files:** `scripts/demo.sh`, `src/cityflow/report/__init__.py`, `src/cityflow/report/figures.py`; modify `Makefile`, `pyproject.toml` (extra `report = ["matplotlib>=3.9"]`), `README.md`; tests `tests/report/test_figures.py`.

**Interfaces:**
- `make demo` — start the stack, wait for health, load zones and data already in `data/` into Postgres, start a trip replay in the background, print and open the dashboard URL. Safe to rerun.
- `python -m cityflow.report.figures --out docs/report/figures` — PNG figures (demand by hour/day, CBD vs. non-CBD trend, DiD estimates, weather effects, forecast error by horizon, pipeline volumes) and `docs/report/results.json` with the headline numbers. Skips a figure when its table is empty.

**Tests:** each figure function writes a PNG from a small synthetic frame; `results.json` keys.

### Task 4.D (after the backfill): report and slides

Findings and recommendations for a city agency decision-maker, from the full-range results: `docs/report/report.md` and a slide deck.
