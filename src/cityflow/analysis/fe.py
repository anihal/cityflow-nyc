"""OLS with high-dimensional fixed effects by within-transformation, clustered standard errors.

Dummy columns for every fixed effect level do not fit in memory on a laptop (263 zones x 168
hours of week = 44,184 dummies on millions of zone-hours). By the Frisch-Waugh-Lovell theorem,
the slope coefficients equal those of OLS on data with the fixed effects partialled out.
``demean`` partials them out by alternating projections: subtract the group means of each
fixed effect in turn until no group mean is left. One pass is exact only on a balanced panel.

The cluster-robust variance uses the same small-sample factor as statsmodels on the full dummy
model: G/(G-1) * (N-1)/(N-K), where K counts the absorbed fixed effect levels too.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd
import statsmodels.api as sm


@dataclass
class FeResult:
    params: dict[str, float]
    std_errors: dict[str, float]
    n_obs: int
    n_clusters: int


def _codes(df: pd.DataFrame, group: str | list[str]) -> np.ndarray:
    if isinstance(group, str):
        return pd.factorize(df[group])[0]
    return df.groupby(group, sort=False).ngroup().to_numpy()


def demean(
    df: pd.DataFrame,
    columns: list[str],
    groups: list[str | list[str]],
    tol: float = 1e-10,
    max_iter: int = 1000,
) -> pd.DataFrame:
    """Return `columns` of `df` with the means of every group in `groups` removed.

    A group is one column name or a list of column names (their combination is one effect).
    """
    values = df[columns].to_numpy(dtype=float, copy=True)
    codes = [_codes(df, g) for g in groups]
    counts = [np.bincount(c) for c in codes]
    scale = max(1.0, float(np.abs(values).max(initial=0.0)))
    for _ in range(max_iter):
        largest = 0.0
        for c, n in zip(codes, counts, strict=True):
            for j in range(values.shape[1]):
                means = np.bincount(c, weights=values[:, j]) / n
                values[:, j] -= means[c]
                largest = max(largest, float(np.abs(means).max()))
        if largest < tol * scale:
            break
    else:
        raise RuntimeError(f"fixed effect demeaning did not converge in {max_iter} sweeps")
    return pd.DataFrame(values, columns=columns, index=df.index)


def fe_ols(
    df: pd.DataFrame,
    y: str,
    x: list[str],
    fixed_effects: list[str | list[str]],
    cluster: str,
) -> FeResult:
    """OLS of `y` on `x` with `fixed_effects` absorbed; standard errors clustered by `cluster`.

    Assumes the fixed effects form one connected set, so they absorb
    sum(levels) - (number of effects - 1) degrees of freedom (one intercept).
    """
    within = demean(df, [y, *x], fixed_effects)
    model = sm.OLS(within[y].to_numpy(), within[x].to_numpy())
    groups = pd.factorize(df[cluster])[0]
    fit = model.fit(cov_type="cluster", cov_kwds={"groups": groups})

    n, k = len(df), len(x)
    absorbed = sum(int(_codes(df, g).max()) + 1 for g in fixed_effects) - (len(fixed_effects) - 1)
    # statsmodels scales by (N-1)/(N-k); the dummy model has k + absorbed parameters.
    factor = (n - k) / (n - k - absorbed)
    se = np.sqrt(np.diag(fit.cov_params()) * factor)
    return FeResult(
        params=dict(zip(x, map(float, fit.params), strict=True)),
        std_errors=dict(zip(x, map(float, se), strict=True)),
        n_obs=n,
        n_clusters=int(groups.max()) + 1,
    )
