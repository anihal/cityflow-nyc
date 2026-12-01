"""Context data joined to trip demand: weather, subway entries, zone reference, holidays.

Modules that use geopandas (``zones``, ``subway.station_zone_map``) run locally only.
Spark parts (``weather``, ``subway.subway_zone_hour``, ``join_context``) also run on Dataproc.
"""
