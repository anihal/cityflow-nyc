import re
from pathlib import Path

SCHEMA_PATH = Path(__file__).parents[2] / "src" / "cityflow" / "db" / "schema.sql"

EXPECTED_KEYS = {
    "zones": ["zone_id"],
    "zone_hour_demand": ["zone_id", "hour_ts", "service"],
    "weather_hourly": ["hour_ts"],
    "subway_hourly_zone": ["zone_id", "hour_ts"],
    "stream_zone_15min": ["zone_id", "window_start"],
    "demand_baseline": ["zone_id", "hour_of_week"],
    "anomalies": ["zone_id", "window_start", "metric"],
    "forecasts": ["zone_id", "target_hour", "horizon_h", "model"],
    "forecast_metrics": ["model", "horizon_h", "eval_start"],
    "congestion_did": ["metric"],
    "weather_effects": ["factor", "metric"],
    "pipeline_runs": ["run_id"],
}


def _schema() -> str:
    text = SCHEMA_PATH.read_text()
    return "\n".join(line.split("--", 1)[0] for line in text.splitlines())


def _tables() -> dict[str, str]:
    pattern = re.compile(
        r"CREATE TABLE IF NOT EXISTS (\w+)\s*\((.*?)\);", re.DOTALL | re.IGNORECASE
    )
    return {m.group(1): m.group(2) for m in pattern.finditer(_schema())}


def test_schema_has_all_tables():
    assert set(_tables()) == set(EXPECTED_KEYS)


def test_schema_primary_keys():
    for table, body in _tables().items():
        pk = re.search(r"PRIMARY KEY \(([^)]*)\)", body)
        assert pk, table
        assert [c.strip() for c in pk.group(1).split(",")] == EXPECTED_KEYS[table], table


def test_schema_is_idempotent():
    for stmt in (s.strip() for s in _schema().split(";")):
        if stmt:
            assert re.match(r"CREATE (TABLE|INDEX) IF NOT EXISTS", stmt, re.IGNORECASE), stmt


def test_schema_has_time_indexes():
    schema = _schema()
    assert re.search(r"ON zone_hour_demand \(hour_ts\)", schema)
    assert re.search(r"ON stream_zone_15min \(window_start\)", schema)
