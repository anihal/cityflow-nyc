from pathlib import Path

from cityflow.config import get_settings


def test_defaults(monkeypatch):
    for var in ("CITYFLOW_DATA_DIR", "CITYFLOW_POSTGRES_DSN", "CITYFLOW_KAFKA_BOOTSTRAP"):
        monkeypatch.delenv(var, raising=False)
    s = get_settings()
    assert s.data_dir == Path("data")
    assert s.raw_dir == Path("data/raw")
    assert s.kafka_bootstrap == "localhost:9092"


def test_env_override(monkeypatch):
    monkeypatch.setenv("CITYFLOW_DATA_DIR", "/lake")
    assert get_settings().agg_dir == Path("/lake/agg")


def test_lake_uri(monkeypatch):
    monkeypatch.setenv("CITYFLOW_LAKE_URI", "hdfs:///user/na4132/cityflow/")
    assert get_settings().lake("clean", "trips") == "hdfs:///user/na4132/cityflow/clean/trips"
