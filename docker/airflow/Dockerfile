# Airflow standalone. Metadata DB lives in the shared Postgres. Build context: repo root.
FROM apache/airflow:2.10.5-python3.12

ARG AIRFLOW_VERSION=2.10.5

# Google Cloud CLI (official apt repository) for the Dataproc scripts over IAP SSH.
# openssh-client: gcloud compute ssh/scp. zip: scripts/dataproc/package.sh.
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends apt-transport-https ca-certificates curl gnupg \
    openssh-client zip \
 && curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg \
    | gpg --dearmor -o /usr/share/keyrings/cloud.google.gpg \
 && echo "deb [signed-by=/usr/share/keyrings/cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" \
    > /etc/apt/sources.list.d/google-cloud-sdk.list \
 && apt-get update \
 && apt-get install -y --no-install-recommends google-cloud-cli \
 && apt-get clean \
 && rm -rf /var/lib/apt/lists/*
USER airflow

# Editable install with the geo extra (build_ref runs in the stage_context step). At runtime the repo bind mount replaces /opt/cityflow with the live source.
COPY --chown=airflow:root pyproject.toml README.md /opt/cityflow/
COPY --chown=airflow:root src /opt/cityflow/src
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "pyspark==3.5.10" -e "/opt/cityflow[geo]"
