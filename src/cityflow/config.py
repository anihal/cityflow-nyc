"""Shared settings for every CityFlow component. Values come from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

TRIPS_TOPIC = "cityflow.trips.replay"
MTA_RT_TOPIC = "cityflow.mta.realtime"

# Services in the TLC trip record files. Keys are our names, values are TLC file prefixes.
TLC_SERVICES = {
    "yellow": "yellow_tripdata",
    "green": "green_tripdata",
    "fhv": "fhv_tripdata",
    "fhvhv": "fhvhv_tripdata",
}

CONGESTION_PRICING_START = "2025-01-05"  # first day the Manhattan CBD toll applied


@dataclass(frozen=True)
class Settings:
    data_dir: Path  # local disk: downloads, small exports
    lake_uri: str  # Spark data lake root: local path, hdfs:///..., or gs://...
    postgres_dsn: str
    kafka_bootstrap: str

    def lake(self, *parts: str) -> str:
        """Return a Spark-readable URI under the lake root, e.g. lake("clean", "trips")."""
        return "/".join([self.lake_uri.rstrip("/"), *parts])

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def clean_dir(self) -> Path:
        return self.data_dir / "clean"

    @property
    def agg_dir(self) -> Path:
        return self.data_dir / "agg"


def get_settings() -> Settings:
    return Settings(
        data_dir=Path(os.environ.get("CITYFLOW_DATA_DIR", "data")),
        lake_uri=os.environ.get("CITYFLOW_LAKE_URI", "data"),
        postgres_dsn=os.environ.get(
            "CITYFLOW_POSTGRES_DSN", "postgresql://cityflow:cityflow@localhost:5432/cityflow"
        ),
        kafka_bootstrap=os.environ.get("CITYFLOW_KAFKA_BOOTSTRAP", "127.0.0.1:9092"),
    )
