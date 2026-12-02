"""Congestion pricing: difference-in-differences, CBD zones vs other zones, before vs after.

Model, on zone-day observations::

    metric ~ in_cbd:post + C(zone_id) + C(week)

Zone fixed effects absorb the ``in_cbd`` main effect and week fixed effects absorb the ``post``
main effect, so only the interaction is estimated. Its coefficient is the toll effect under
parallel trends. Standard errors are clustered by zone (the unit of treatment), which allows
any serial correlation within a zone. The fixed effects are absorbed by a within-transformation
(``cityflow.analysis.fe``); the estimate and standard error equal those of the dummy model.

Choices:

- Observations are zone-days, unweighted. Each zone counts by its days, not by its trips, so
  the estimate is the effect on a typical zone, and a few busy Midtown zones do not dominate.
- Trip metrics use log(trips + 1): a zone-day with 0 trips stays in the sample, and the
  estimate reads as an approximate relative change (exp(b) - 1).
- Zones with a pre-period mean below ``min_daily`` (1 trip or 1 subway entry per day) are
  dropped. Their log metric is mostly 0 and adds noise, not information. The filter uses the
  pre-period only, so it cannot select on the outcome of the toll.
- ``avg_duration_min`` and ``avg_fare`` use zone-days with at least one trip.
- ``service=None`` sums trips over SERVICES and weights averages by trips ("_all" metrics).
- ``log_subway_entries`` is per zone-day; it has no service.

Sample (``same_season``): Jan 5 - Jun 30 of each year, so the toll period (2025) is compared
with the same calendar days of 2024. CBD and other zones have different seasonal patterns
(tourism, summer office lulls); week fixed effects remove only the seasonality they share.
On the full 2024-01 .. 2025-06 range the 2024-07-01 placebo is clearly non-zero, which is that
seasonal difference. The CLI prints the full-range estimates as a robustness check.

Services: yellow, fhvhv and all services together. Green cabs may not pick up in the CBD, so a
green-only CBD estimate is noise; green trips still count in the "_all" metrics.

Pre-trend check (``placebo``): the same model on pre-period data only, with a fake start date
(``PLACEBO_START``, 2024-04-01: Jan 5 - Mar 31 vs Apr 1 - Jun 30 of 2024). An estimate far from 0
means CBD and other zones were already on different paths, and the main estimate is suspect.
This check also mixes in spring-vs-winter seasonal differences, so read it as a warning sign,
not a proof. Rows are named ``<metric>_placebo``.

CLI: ``python -m cityflow.analysis.congestion_did`` reads PostgreSQL, writes ``congestion_did``.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date

import numpy as np
import pandas as pd

from cityflow.analysis.fe import fe_ols
from cityflow.analysis.panel import SERVICES, zone_day_panel
from cityflow.runs import RunStats

METRICS = ("log_trips", "avg_duration_min", "avg_fare", "log_subway_entries")
PLACEBO_START = "2024-04-01"
SEASON = ((1, 5), (6, 30))  # (month, day) first and last day kept in each year
DID_SERVICES = ("yellow", "fhvhv")
MIN_DAILY = 1.0
TABLE = "congestion_did"


@dataclass
class DidResult:
    metric: str
    estimate: float
    std_error: float
    pre_in: float
    pre_out: float
    post_in: float
    post_out: float
    n_obs: int
    n_zones: int

    def as_row(self) -> dict:
        """Return a dict with the ``congestion_did`` column names and values."""
        return {
            "metric": self.metric,
            "estimate": self.estimate,
            "std_error": self.std_error,
            "pre_in": self.pre_in,
            "pre_out": self.pre_out,
            "post_in": self.post_in,
            "post_out": self.post_out,
        }


def _by_zone_day(panel: pd.DataFrame, service: str | None) -> pd.DataFrame:
    """Return one row per (zone_id, date) for `service`, or summed over services for None."""
    if service is not None:
        if service not in SERVICES:
            raise ValueError(f"unknown service {service!r}; expected one of {SERVICES}")
        return panel[panel["service"] == service]
    df = panel.copy()
    keys = ["zone_id", "date", "in_cbd", "post", "week"]
    agg = {"trips": ("trips", "sum")}
    for col in ("avg_duration_min", "avg_fare"):
        has = df[col].notna()
        df[f"{col}_w"] = df["trips"].where(has, 0)
        df[f"{col}_x"] = (df[col] * df["trips"]).where(has, 0)
        agg[f"{col}_w"] = (f"{col}_w", "sum")
        agg[f"{col}_x"] = (f"{col}_x", "sum")
    out = df.groupby(keys, as_index=False).agg(**agg)
    for col in ("avg_duration_min", "avg_fare"):
        out[col] = out[f"{col}_x"] / out[f"{col}_w"].replace(0, np.nan)
    return out


def _metric_frame(
    panel: pd.DataFrame, metric: str, service: str | None, min_daily: float
) -> tuple[pd.DataFrame, str]:
    """Return (rows with column ``y``, result name) for one metric."""
    if metric not in METRICS:
        raise ValueError(f"unknown metric {metric!r}; expected one of {METRICS}")
    if metric == "log_subway_entries":
        df = panel.drop_duplicates(["zone_id", "date"]).dropna(subset=["subway_entries"])
        count, name = "subway_entries", metric
    else:
        df = _by_zone_day(panel, service)
        count, name = "trips", f"{metric}_{service or 'all'}"

    pre_mean = df[~df["post"]].groupby("zone_id")[count].mean()
    keep = pre_mean.index[pre_mean >= min_daily]
    df = df[df["zone_id"].isin(keep)].copy()

    if metric in ("log_trips", "log_subway_entries"):
        df["y"] = np.log1p(df[count].astype(float))
    else:
        df["y"] = df[metric]
        df = df.dropna(subset=["y"])
    df["treat"] = (df["in_cbd"] & df["post"]).astype(float)
    return df, name


def estimate(
    panel: pd.DataFrame, metric: str, service: str | None, min_daily: float = MIN_DAILY
) -> DidResult:
    """Estimate the DiD coefficient of in_cbd:post for `metric` (see module docstring).

    Raise ValueError when a group (pre/post x in/out of the CBD) has no rows.
    """
    df, name = _metric_frame(panel, metric, service, min_daily)
    means = df.groupby(["in_cbd", "post"])["y"].mean()
    for in_cbd in (True, False):
        for post in (False, True):
            if (in_cbd, post) not in means.index:
                where = "CBD" if in_cbd else "non-CBD"
                raise ValueError(
                    f"{name}: no {where} rows in the {'post' if post else 'pre'} period"
                )
    fit = fe_ols(df, "y", ["treat"], ["zone_id", "week"], cluster="zone_id")
    return DidResult(
        metric=name,
        estimate=fit.params["treat"],
        std_error=fit.std_errors["treat"],
        pre_in=float(means[(True, False)]),
        pre_out=float(means[(False, False)]),
        post_in=float(means[(True, True)]),
        post_out=float(means[(False, True)]),
        n_obs=fit.n_obs,
        n_zones=fit.n_clusters,
    )


def placebo(
    panel: pd.DataFrame,
    metric: str,
    service: str | None,
    fake_start: str = PLACEBO_START,
    min_daily: float = MIN_DAILY,
) -> DidResult:
    """Run `estimate` on pre-period rows only, with `post` moved to `fake_start`."""
    pre = panel[~panel["post"]].copy()
    pre["post"] = pre["date"] >= date.fromisoformat(fake_start)
    res = estimate(pre, metric, service, min_daily)
    res.metric = f"{res.metric}_placebo"
    return res


def same_season(panel: pd.DataFrame) -> pd.DataFrame:
    """Keep rows dated Jan 5 - Jun 30 (``SEASON``) of every year."""
    (m0, d0), (m1, d1) = SEASON
    md = pd.to_datetime(panel["date"])
    key = md.dt.month * 100 + md.dt.day
    return panel[(key >= m0 * 100 + d0) & (key <= m1 * 100 + d1)]


def _specs() -> list[tuple[str, str | None]]:
    specs = [(m, s) for m in METRICS if m != "log_subway_entries" for s in (*DID_SERVICES, None)]
    return [*specs, ("log_subway_entries", None)]


def run_all(
    panel: pd.DataFrame, placebo_start: str = PLACEBO_START, min_daily: float = MIN_DAILY
) -> list[DidResult]:
    """Estimate every metric x service, and its placebo. Print and skip specs without data."""
    results = []
    for metric, service in _specs():
        for fn, kwargs in (
            (estimate, {}),
            (placebo, {"fake_start": placebo_start}),
        ):
            try:
                results.append(fn(panel, metric, service, min_daily=min_daily, **kwargs))
            except ValueError as err:
                print(f"skip {fn.__name__}: {err}")
    return results


def fee_check(panel: pd.DataFrame) -> pd.DataFrame:
    """Sum the CBD toll charged on pickups by (in_cbd, post), with the fee per trip.

    Validation: the fee is 0 before CONGESTION_PRICING_START and > 0 after, most in CBD zones.
    """
    out = panel.groupby(["in_cbd", "post"], as_index=False)[["trips", "cbd_fee_total"]].sum()
    out["fee_per_trip"] = out["cbd_fee_total"] / out["trips"].replace(0, np.nan)
    return out


def write_results(conn, results: list[DidResult]) -> int:
    """Replace the rows of ``congestion_did`` with `results`. The caller commits."""
    from cityflow.db.writer import upsert_rows

    conn.execute(f"DELETE FROM {TABLE}")
    return upsert_rows(conn, TABLE, [r.as_row() for r in results], ["metric"])


def write_run(conn, stats: RunStats) -> None:
    from cityflow.db.writer import upsert_rows

    upsert_rows(conn, "pipeline_runs", [stats.as_row()], ["run_id"])


def run(conn, placebo_start: str = PLACEBO_START, min_daily: float = MIN_DAILY, write=True):
    """Read the panel from `conn`, estimate everything, print, and write. Return the results."""
    stats = RunStats(job="congestion_did")
    panel = zone_day_panel(conn)
    stats.records_in = len(panel)
    dates = panel["date"]
    print(
        f"panel: {len(panel)} rows, {panel['zone_id'].nunique()} zones, "
        f"{dates.nunique()} dates ({dates.min()} .. {dates.max()}), "
        f"{int(panel['post'].sum())} post-period rows"
    )
    print("CBD fee check (pickups):")
    print(fee_check(panel).to_string(index=False))

    def show(title: str, res: list[DidResult]) -> None:
        if res:
            table = pd.DataFrame(
                [{**r.as_row(), "n_obs": r.n_obs, "n_zones": r.n_zones} for r in res]
            )
            print(title)
            print(table.to_string(index=False, float_format=lambda v: f"{v:.4f}"))

    results = run_all(same_season(panel), placebo_start, min_daily)
    show("Same season (Jan 5 - Jun 30, 2025 vs 2024), written to the table:", results)
    full = [estimate(panel, m, s, min_daily) for m, s in _specs()]
    show("Robustness, full range 2024-01 .. 2025-06 (not written):", full)
    if write:
        stats.records_out = write_results(conn, results)
        write_run(conn, stats.finish())
        print(f"{stats.records_out} rows upserted into {TABLE}")
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Congestion pricing difference-in-differences.")
    parser.add_argument("--placebo-start", default=PLACEBO_START)
    parser.add_argument("--min-daily", type=float, default=MIN_DAILY)
    parser.add_argument("--dry-run", action="store_true", help="estimate and print, no writes")
    args = parser.parse_args(argv)

    from cityflow.db import connect

    with connect() as conn:
        results = run(conn, args.placebo_start, args.min_daily, write=not args.dry_run)
    return len(results)


if __name__ == "__main__":
    main()
