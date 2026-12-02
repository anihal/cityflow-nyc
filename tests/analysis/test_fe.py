import numpy as np
import pandas as pd
import pytest
import statsmodels.formula.api as smf

from cityflow.analysis.fe import demean, fe_ols


def _unbalanced_panel(seed=3):
    rng = np.random.default_rng(seed)
    zones, weeks = 12, 10
    df = pd.DataFrame(
        [(z, w) for z in range(zones) for w in range(weeks) for _ in range(3)],
        columns=["zone_id", "week"],
    )
    df["treat"] = ((df.zone_id < 4) & (df.week >= 6)).astype(float)
    df["x2"] = rng.normal(size=len(df))
    df["y"] = (
        rng.normal(size=zones)[df.zone_id]
        + rng.normal(size=weeks)[df.week]
        + 0.3 * df.treat
        + 0.1 * df.x2
        + rng.normal(0, 0.2, len(df))
    )
    # Drop 15% of rows so the panel is unbalanced and one demeaning pass is not exact.
    return df[rng.random(len(df)) > 0.15].reset_index(drop=True)


def test_demean_removes_group_means():
    df = _unbalanced_panel()
    out = demean(df, ["y"], ["zone_id", "week"])
    assert np.abs(out.groupby(df.zone_id).y.mean()).max() < 1e-8
    assert np.abs(out.groupby(df.week).y.mean()).max() < 1e-8


def test_within_matches_dummy_regression():
    df = _unbalanced_panel()
    res = fe_ols(df, "y", ["treat", "x2"], ["zone_id", "week"], cluster="zone_id")

    dummies = smf.ols("y ~ treat + x2 + C(zone_id) + C(week)", data=df).fit(
        cov_type="cluster", cov_kwds={"groups": df.zone_id}
    )
    for name in ("treat", "x2"):
        assert res.params[name] == pytest.approx(dummies.params[name], abs=1e-8)
        assert res.std_errors[name] == pytest.approx(dummies.bse[name], rel=1e-6)
    assert res.n_obs == len(df)
    assert res.n_clusters == 12
