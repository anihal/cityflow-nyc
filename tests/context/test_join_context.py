import json

import pandas as pd
import pytest

from cityflow.config import Settings
from cityflow.context.join_context import join_month

pytestmark = pytest.mark.spark


def test_join_month_writes_agg_and_run(spark, hadoop_fs, tmp_path):
    (tmp_path / "raw" / "weather").mkdir(parents=True)
    (tmp_path / "raw" / "weather" / "central_park_2024.csv").write_text(
        "ts,temp_c,precip_mm,snow_mm\n2024-01-01 00:00:00,5.0,0.0,0.0\n"
        "2024-01-01 01:00:00,4.0,1.0,0.0\n"
    )
    (tmp_path / "raw" / "mta_ridership").mkdir(parents=True)
    (tmp_path / "raw" / "mta_ridership" / "2024-01.csv").write_text(
        "transit_timestamp,transit_mode,station_complex_id,station_complex,borough,"
        "latitude,longitude,ridership,transfers\n"
        "2024-01-01T00:00:00.000,subway,1,A,M,40.7,-73.9,10.0,0.0\n"
        "2024-01-01T00:00:00.000,subway,2,B,M,40.7,-73.9,5.0,0.0\n"
        "2024-01-01T00:00:00.000,subway,9,C,M,40.7,-73.9,3.0,0.0\n"
    )
    (tmp_path / "ref" / "station_zone").mkdir(parents=True)
    pd.DataFrame({"station_complex_id": ["1", "2"], "zone_id": [161, 161]}).to_parquet(
        tmp_path / "ref" / "station_zone" / "station_zone.parquet", index=False
    )
    settings = Settings(
        data_dir=tmp_path, lake_uri=str(tmp_path), postgres_dsn="", kafka_bootstrap=""
    )

    stats = join_month(spark, 2024, 1, settings)

    assert (stats.records_in, stats.records_out, stats.records_dropped) == (3, 2, 1)
    subway = spark.read.parquet(str(tmp_path / "agg" / "subway_zone_hour")).collect()
    assert [(r.zone_id, r.entries, r.year, r.month) for r in subway] == [(161, 15, 2024, 1)]
    assert spark.read.parquet(str(tmp_path / "agg" / "weather_hourly")).count() == 2
    run_files = list((tmp_path / "_runs" / stats.run_id).glob("part-*.json"))
    assert json.loads(run_files[0].read_text())["status"] == "success"
