"""Subway entries per taxi zone and hour.

``station_zone_map`` places each MTA station complex in a taxi zone (geopandas, local only).
``subway_zone_hour`` sums hourly ridership per zone in Spark (runs on Dataproc).
Ridership counts entries (OMNY and MetroCard taps) at every station complex in the MTA
hourly ridership dataset, which includes the Staten Island Railway and the Roosevelt
Island Tram.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SUBWAY_COLUMNS = ["zone_id", "hour_ts", "entries"]
STATION_ZONE_COLUMNS = ["station_complex_id", "zone_id"]

if TYPE_CHECKING:  # pandas and geopandas are local only; Dataproc imports this module too.
    import pandas as pd


def station_coordinates(ridership_csvs: list[Path]) -> pd.DataFrame:
    """Return one row per station complex with the median ``latitude`` and ``longitude``."""
    import pandas as pd

    frames = [
        pd.read_csv(
            p,
            usecols=["station_complex_id", "latitude", "longitude"],
            dtype={"station_complex_id": str},
        )
        for p in ridership_csvs
    ]
    coords = pd.concat(frames).dropna()
    return coords.groupby("station_complex_id", as_index=False)[["latitude", "longitude"]].median()


def station_zone_map(ridership_csv: Path | list[Path], zones_shp_zip: Path) -> pd.DataFrame:
    """Map each station complex to the taxi zone that contains it.

    Point in polygon after reprojecting station lat/lon (EPSG:4326) to the shapefile CRS.
    A station outside every zone (on a pier or the shore line) gets the nearest zone.
    Returns columns ``station_complex_id`` (str) and ``zone_id`` (int).
    """
    import geopandas as gpd
    import pandas as pd

    from cityflow.context.zones import read_zones

    csvs = ridership_csv if isinstance(ridership_csv, list) else [ridership_csv]
    coords = station_coordinates([Path(p) for p in csvs])
    zones = read_zones(zones_shp_zip)[["zone_id", "geometry"]]
    stations = gpd.GeoDataFrame(
        coords[["station_complex_id"]],
        geometry=gpd.points_from_xy(coords.longitude, coords.latitude),
        crs="EPSG:4326",
    ).to_crs(zones.crs)

    inside = gpd.sjoin(stations, zones, how="left", predicate="within")
    inside = inside.drop_duplicates("station_complex_id")
    missing = inside["zone_id"].isna()
    if missing.any():
        nearest = gpd.sjoin_nearest(stations[missing.to_numpy()], zones, how="left")
        nearest = nearest.drop_duplicates("station_complex_id").set_index("station_complex_id")
        inside.loc[missing, "zone_id"] = (
            inside.loc[missing, "station_complex_id"].map(nearest["zone_id"]).to_numpy()
        )
    out = pd.DataFrame(
        {
            "station_complex_id": inside["station_complex_id"].astype(str).to_numpy(),
            "zone_id": inside["zone_id"].astype("int32").to_numpy(),
        }
    )
    return out.sort_values("station_complex_id").reset_index(drop=True)


def subway_zone_hour(
    spark: SparkSession, ridership: DataFrame, station_zone: DataFrame
) -> DataFrame:
    """Sum ``ridership`` per (zone_id, hour_ts). Stations without a zone are dropped.

    `ridership` has the raw MTA columns ``transit_timestamp``, ``station_complex_id``,
    ``ridership``; `station_zone` has ``station_complex_id``, ``zone_id``.
    """
    # hour_ts: New York wall-clock time truncated to the hour. The session runs in UTC, so
    # the naive wall-clock value stays unchanged and lands in timestamptz at UTC offset 0.
    hour_ts = F.date_trunc("hour", F.to_timestamp(F.col("transit_timestamp").cast("string")))
    rides = ridership.select(
        F.col("station_complex_id").cast("string").alias("station_complex_id"),
        hour_ts.alias("hour_ts"),
        F.col("ridership").cast("double").alias("ridership"),
    )
    zones = station_zone.select(
        F.col("station_complex_id").cast("string").alias("station_complex_id"),
        F.col("zone_id").cast("int").alias("zone_id"),
    )
    return (
        rides.join(zones, "station_complex_id", "inner")
        .where(F.col("hour_ts").isNotNull())
        .groupBy("zone_id", "hour_ts")
        .agg(F.round(F.sum("ridership")).cast("int").alias("entries"))
        .select(*SUBWAY_COLUMNS)
    )
