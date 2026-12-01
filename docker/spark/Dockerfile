# Single Spark container (local[*]) for the streaming job and dev runs.
# Batch jobs at scale run on Dataproc. Build context: repo root.
FROM apache/spark:3.5.10-java17-python3

ARG SPARK_VERSION=3.5.10
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
ARG POSTGRES_JDBC_VERSION=42.7.15

USER root

# The base image is Ubuntu 22.04 (Python 3.10). The project needs Python >= 3.11.
RUN set -ex; \
    apt-get update; \
    apt-get install -y --no-install-recommends python3.11 python3.11-venv curl; \
    rm -rf /var/lib/apt/lists/*; \
    python3.11 -m venv /opt/venv

# Preload the Kafka source for Structured Streaming and the PostgreSQL JDBC driver.
RUN set -ex; \
    M=https://repo1.maven.org/maven2; \
    cd /opt/spark/jars; \
    curl -fsSLO $M/org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar; \
    curl -fsSLO $M/org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar; \
    curl -fsSLO $M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar; \
    curl -fsSLO $M/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar; \
    curl -fsSLO $M/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar; \
    chmod 644 *.jar

ENV PATH=/opt/venv/bin:/opt/spark/bin:$PATH \
    PYSPARK_PYTHON=/opt/venv/bin/python \
    PYSPARK_DRIVER_PYTHON=/opt/venv/bin/python \
    SPARK_HOME=/opt/spark

# Editable install. At runtime the repo bind mount replaces /opt/cityflow with the live source.
COPY pyproject.toml README.md /opt/cityflow/
COPY src /opt/cityflow/src
RUN pip install --no-cache-dir "pyspark==${SPARK_VERSION}" -e "/opt/cityflow[dev]" \
    && chown -R spark:spark /opt/cityflow

USER spark
WORKDIR /opt/cityflow
CMD ["sleep", "infinity"]
