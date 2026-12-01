import getpass
import os
import sys
import time

import pytest

# Java 18+ hides JDK internals that Spark 3.5 uses. These flags open them again.
# They are harmless on Java 17.
_ADD_OPENS = " ".join(
    f"--add-opens=java.base/{pkg}=ALL-UNNAMED"
    for pkg in (
        "java.lang",
        "java.lang.invoke",
        "java.lang.reflect",
        "java.io",
        "java.net",
        "java.nio",
        "java.util",
        "java.util.concurrent",
        "java.util.concurrent.atomic",
        "sun.nio.ch",
        "sun.nio.cs",
        "sun.util.calendar",
    )
)


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault(
        "PYSPARK_SUBMIT_ARGS", f'--driver-java-options "{_ADD_OPENS}" pyspark-shell'
    )
    # Java 23+ removed Subject.getSubject, which Hadoop uses to find the user.
    # Spark reads SPARK_USER first and skips that call.
    os.environ.setdefault("SPARK_USER", getpass.getuser())
    # Workers must use the same Python as the driver.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # TLC timestamps are naive wall-clock times; get_spark uses a UTC session.
    # Run Python in UTC too, so naive test datetimes keep their wall-clock value.
    os.environ["TZ"] = "UTC"
    time.tzset()
    from cityflow.batch.spark import get_spark

    session = get_spark("cityflow-tests", master="local[2]")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def hadoop_fs(spark):
    """Skip when the JVM cannot use the Hadoop FileSystem.

    Spark 3.5 bundles Hadoop 3.3.4, which calls Subject.getSubject. JDK 24+ always
    throws there, so any Parquet read or write fails. Use Java 17 or 21.
    """
    version = spark.sparkContext._jvm.System.getProperty("java.specification.version")
    if int(version.split(".")[-1] if version.startswith("1.") else version) >= 24:
        pytest.skip(f"Hadoop FileSystem I/O needs Java <= 23; this JVM is Java {version}")
