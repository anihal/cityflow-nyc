# CityFlow NYC

Real-time urban mobility analytics and demand prediction for New York City.

CityFlow combines NYC TLC trip records, MTA subway ridership, NOAA weather and 311 data in one
pipeline. It processes them with Spark and Kafka, then uses the result to:

- show demand by zone, hour, day and season
- measure the effect of Manhattan congestion pricing (difference-in-differences)
- forecast zone demand 1 to 3 hours ahead (Spark MLlib, compared to a last-week baseline)
- flag anomalies on a replayed trip stream

See the [proposal](docs/proposal/BigData_CityFlow_Proposal.pdf) and the
[project plan](docs/plans/2026-12-01-cityflow-roadmap.md).

## Architecture

| Path | Flow |
|------|------|
| Batch | Airflow → download → PySpark → Parquet (raw / clean / agg) → PostgreSQL |
| Streaming | Trip replay + MTA feed → Kafka → Spark Structured Streaming (15-min windows) → PostgreSQL |
| Serving | PostgreSQL → Streamlit dashboard |

All services run in Docker (`docker compose up`).

## Repository layout

```
src/cityflow/
  config.py      shared settings, topic names, data lake paths
  ingest/        downloaders for TLC, zones, MTA ridership, weather
  batch/         PySpark cleaning, joins, aggregates
  streaming/     Kafka replay producer, Structured Streaming jobs
  ml/            demand forecast, anomaly baselines
  analysis/      congestion pricing study
  db/            PostgreSQL schema and writers
  dashboard/     Postgres queries and figures for the Streamlit pages
  report/        static report figures and headline numbers
dags/            Airflow DAGs
dashboard/       Streamlit app
docker/          Dockerfiles and service config
tests/
scripts/         demo, Dataproc helpers
data/            local data lake (git-ignored)
```

## Local setup

```bash
uv venv --python 3.12
uv pip install -e '.[dev,geo,report]'
cp .env.example .env
pytest
```

If the repo is in an iCloud-synced folder (for example `~/Desktop`), keep the venv outside it.
iCloud marks the venv's `.pth` files hidden, and Python then skips them (`No module named
'cityflow'`):

```bash
uv venv --python 3.12 ~/.venvs/cityflow-nyc && ln -s ~/.venvs/cityflow-nyc .venv
```

Spark tests need Java 17: `brew install openjdk@17`, then `make test-spark`. Dataproc commands: `make stage`, `make submit`, `make lake-ls` (see [docs/dataproc.md](docs/dataproc.md)).

## Run the stack

```bash
make up      # build and start all services
make ps      # service status
make logs    # follow logs
make down    # stop
```

| Service | Address | Notes |
|---------|---------|-------|
| Kafka | `127.0.0.1:9092` (in Docker: `kafka:29092`) | `kafka-init` creates the topics, 6 partitions each |
| PostgreSQL | `localhost:5432` | databases `cityflow` and `airflow`, credentials from `.env` |
| Spark | `docker compose exec spark spark-submit ...` | one `local[*]` container with the Kafka connector; UI on `localhost:4040` |
| Airflow | http://localhost:8081 | login `admin` / `AIRFLOW_ADMIN_PASSWORD` from `.env` |
| Dashboard | http://localhost:8501 | Streamlit |

Run `cp .env.example .env` before `make up`. Every port binds to `127.0.0.1` only.
The repo mounts at `/opt/cityflow` in every CityFlow container. Heavy batch jobs run on
Dataproc, not in this stack.

## Demo

```bash
make demo        # start the stack, load data, replay trips, open http://127.0.0.1:8501
make demo-stop   # stop the replay and stream job (the stack keeps running)
```

`make demo` (`scripts/demo.sh`) is safe to rerun. It does these steps:

1. Run `docker compose up -d` and wait for Postgres, Kafka (and its topics) and the dashboard.
2. Upsert each dataset under `data/` into Postgres with `python -m cityflow.db.load <dataset>`:
   `zones`, `zone_hour`, `weather_hourly`, `subway_zone_hour`, `demand_baseline`, `forecasts`,
   `forecast_metrics`, `runs`. It skips a missing folder, and a folder with no changed files
   since its last load.
3. Start the stream job (`zone_demand_stream.py`) in the `spark` container, unless one runs
   already. It fills `stream_zone_15min` and `anomalies`.
4. Replay the first TLC file under `data/raw/tlc/yellow` (else `green`) into Kafka in the
   background. Get one with `python -m cityflow.ingest --sources tlc --services yellow --start
   2024-01 --end 2024-01`. A finished replay does not run again.
5. Print the dashboard URL and open it (macOS).

Logs and PID files go to `.demo/`: `replay.log` and `stream.log`. Settings:

| Variable | Default | Effect |
|----------|---------|--------|
| `DEMO_REPLAY_FILE` | first file in `data/raw/tlc/yellow` (else `green`) | TLC Parquet file to replay |
| `DEMO_REPLAY_LIMIT` | `50000` | events to send |
| `DEMO_REPLAY_SPEEDUP` | `600` | event-time seconds per wall-clock second |
| `DEMO_REPLAY_AGAIN` | unset | `1` replays again after a finished replay (adds to the stream counts) |
| `DEMO_FORCE_LOAD` | unset | `1` loads every dataset again |
| `DEMO_NO_OPEN` | unset | `1` does not open the browser |

## Report figures

```bash
make figures     # python -m cityflow.report.figures --out docs/report/figures
```

This writes PNG figures to `docs/report/figures/` and headline numbers to
`docs/report/results.json`. It reads Postgres (`CITYFLOW_POSTGRES_DSN`) and skips a figure
when its table is empty. It needs the `report` extra (matplotlib).

## Team

| Member | Area |
|--------|------|
| Likhith Goruputi | Kafka producers, streaming input, Airflow DAGs |
| Praneeth Kadem | PySpark cleaning and joins, Parquet layers, Spark SQL |
| Bhavana Peruri | Forecasting, anomaly detection, congestion pricing study |
| Nihal Ajayakumar | PostgreSQL, Streamlit dashboard, report and slides |
