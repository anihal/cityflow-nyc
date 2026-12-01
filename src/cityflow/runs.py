"""Pipeline run statistics. Every batch job records one RunStats row.

Spark jobs on Dataproc cannot reach PostgreSQL, so they write each run as one JSON file
under the lake (``_runs/<run_id>``). The local loader copies those rows to ``pipeline_runs``.
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime


def utcnow() -> datetime:
    return datetime.now(UTC)


def new_run_id(job: str, now: datetime | None = None) -> str:
    """Return a unique run id such as ``clean_trips-20261201T183000Z-1a2b3c``."""
    now = now or utcnow()
    return f"{job}-{now.strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"


@dataclass
class RunStats:
    job: str
    run_id: str = ""
    started_at: datetime = field(default_factory=utcnow)
    finished_at: datetime | None = None
    records_in: int = 0
    records_out: int = 0
    records_dropped: int = 0
    late_records: int = 0
    status: str = "running"

    def __post_init__(self) -> None:
        if not self.run_id:
            self.run_id = new_run_id(self.job, self.started_at)

    def finish(self, status: str = "success") -> RunStats:
        self.finished_at = utcnow()
        self.status = status
        return self

    def as_row(self) -> dict:
        """Return a dict with the ``pipeline_runs`` column names and values."""
        return asdict(self)


def write_run(spark, lake_dir: str, stats: RunStats) -> str:
    """Write ``stats`` as one JSON row to ``<lake_dir>/<run_id>`` and return that path."""
    path = f"{lake_dir.rstrip('/')}/{stats.run_id}"
    row = stats.as_row()
    for key in ("started_at", "finished_at"):
        row[key] = row[key].isoformat() if row[key] else None
    spark.createDataFrame([row]).coalesce(1).write.mode("overwrite").json(path)
    return path
