"""SparkSession factory shared by every batch job."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def get_spark(app_name: str, master: str | None = None) -> SparkSession:
    """Return a SparkSession with UTC time and dynamic partition overwrite.

    Master: `master`, else `SPARK_MASTER`, else `local[*]`. Under spark-submit
    (Dataproc), the submit command already sets the master, so we leave it alone.
    """
    builder = SparkSession.builder.appName(app_name)
    resolved = master or os.environ.get("SPARK_MASTER")
    # spark-submit starts the JVM first and sets PYSPARK_GATEWAY_PORT for Python.
    if resolved is None and "PYSPARK_GATEWAY_PORT" not in os.environ:
        resolved = "local[*]"
    if resolved:
        builder = builder.master(resolved)
    return (
        builder.config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
