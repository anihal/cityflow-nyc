# Airflow standalone. Metadata DB lives in the shared Postgres. Build context: repo root.
FROM apache/airflow:2.10.5-python3.12

ARG AIRFLOW_VERSION=2.10.5

# Editable install. At runtime the repo bind mount replaces /opt/cityflow with the live source.
COPY --chown=airflow:root pyproject.toml README.md /opt/cityflow/
COPY --chown=airflow:root src /opt/cityflow/src
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "pyspark==3.5.10" -e /opt/cityflow
