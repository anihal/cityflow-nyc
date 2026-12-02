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
dags/            Airflow DAGs
dashboard/       Streamlit app
docker/          Dockerfiles and service config
tests/
data/            local data lake (git-ignored)
```

## Local setup

```bash
uv venv --python 3.12
uv pip install -e '.[dev,geo]'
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

## Team

| Member | Area |
|--------|------|
| Likhith Goruputi | Kafka producers, streaming input, Airflow DAGs |
| Praneeth Kadem | PySpark cleaning and joins, Parquet layers, Spark SQL |
| Bhavana Peruri | Forecasting, anomaly detection, congestion pricing study |
| Nihal Ajayakumar | PostgreSQL, Streamlit dashboard, report and slides |
