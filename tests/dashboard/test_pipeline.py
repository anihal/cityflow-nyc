import pandas as pd
import plotly.graph_objects as go

from cityflow.dashboard import pipeline


def _job_month():
    return pd.DataFrame(
        {
            "job": ["clean_trips", "clean_trips", "aggregate"],
            "month": pd.to_datetime(["2026-11-01", "2026-12-01", "2026-12-01"]).date,
            "runs": [2, 3, 1],
            "failed": [0, 1, 0],
            "records_in": [100, 300, 50],
            "records_out": [90, 280, 10],
            "records_dropped": [10, 20, 0],
            "last_started": pd.to_datetime(
                ["2026-11-30 10:00", "2026-12-02 08:00", "2026-12-01 09:00"], utc=True
            ),
        }
    )


def test_sql_builders_pass_limit_as_param():
    sql, params = pipeline.runs_sql(limit=50)
    assert "50" not in sql and params == (50,)
    sql, params = pipeline.failed_runs_sql(limit=20)
    assert "20" not in sql and params == (20,)
    sql, params = pipeline.job_month_sql()
    assert params == (pipeline.LOCAL_TZ,)
    assert "America/New_York" not in sql


def test_local_time_converts_real_utc_instants():
    ts = pd.Series(pd.to_datetime(["2026-12-02 08:00:00+00:00", "2026-07-01 12:00:00+00:00"]))
    out = pipeline.local_time(ts)
    assert out.dt.tz is None
    assert out.tolist() == [pd.Timestamp("2026-12-02 03:00"), pd.Timestamp("2026-07-01 08:00")]


def test_shape_runs_adds_duration_and_drop_rate():
    df = pd.DataFrame(
        {
            "run_id": ["a", "b"],
            "job": ["clean_trips", "clean_trips"],
            "started_at": pd.to_datetime(
                ["2026-12-02 08:00:00+00:00", "2026-12-02 09:00:00+00:00"]
            ),
            "finished_at": pd.to_datetime(["2026-12-02 08:01:30+00:00", None], utc=True),
            "records_in": [200, 0],
            "records_out": [150, 0],
            "records_dropped": [50, 0],
            "late_records": [0, 0],
            "status": ["success", "running"],
        }
    )
    out = pipeline.shape_runs(df)
    assert out["duration_min"].iloc[0] == 1.5
    assert pd.isna(out["duration_min"].iloc[1])
    assert out["drop_pct"].tolist()[0] == 25.0
    assert pd.isna(out["drop_pct"].iloc[1])  # no input records
    assert out["started_at"].iloc[0] == pd.Timestamp("2026-12-02 03:00")


def test_job_summary_totals_per_job():
    out = pipeline.job_summary(_job_month()).set_index("job")
    assert list(out.index) == ["aggregate", "clean_trips"]
    assert out.loc["clean_trips", "runs"] == 5
    assert out.loc["clean_trips", "failed"] == 1
    assert out.loc["clean_trips", "records_in"] == 400
    assert out.loc["clean_trips", "drop_pct"] == 7.5
    assert out.loc["clean_trips", "last_started"] == pd.Timestamp("2026-12-02 03:00")


def test_volume_bars_figure():
    fig = pipeline.volume_bars(_job_month())
    assert isinstance(fig, go.Figure)
    assert {t.name for t in fig.data} == {"Records in", "Records out", "Records dropped"}


def test_empty_frames_shape_cleanly():
    empty = _job_month().iloc[0:0]
    assert pipeline.job_summary(empty).empty
