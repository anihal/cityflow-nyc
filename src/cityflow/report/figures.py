"""Static report figures (PNG) and headline numbers (results.json) from PostgreSQL.

Run: python -m cityflow.report.figures --out docs/report/figures
     [--results docs/report/results.json]

Every figure has a fetch step (one aggregate SQL query; never all of zone_hour_demand) and a
plot step (a pure function: frame -> PNG). A figure whose table is empty is skipped with a log
line. Times: ``hour_ts`` is New York wall-clock time stored at UTC offset 0, so SQL reads it
with ``AT TIME ZONE 'UTC'`` and pandas with ``wall_clock`` (drop the zone, never convert).
"""

from __future__ import annotations

import argparse
import json
import logging
import math
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from cityflow.config import CONGESTION_PRICING_START
from cityflow.dashboard.db import query, wall_clock

log = logging.getLogger(__name__)

QueryFn = Callable[..., pd.DataFrame]

SERVICES = ("yellow", "green", "fhvhv")
DPI = 150
Z95 = 1.96
DAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")

# Categorical slots 1 and 2, plus neutral inks.
BLUE = "#257de0"
ORANGE = "#f47230"
GRAY = "#9a9a9a"
TEXT = "#191919"
TEXT_2 = "#666666"
GRID = "#e6e6e6"

STYLE = {
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "axes.edgecolor": TEXT_2,
    "axes.labelcolor": TEXT,
    "axes.titlesize": 12,
    "axes.titleweight": "bold",
    "axes.labelsize": 10,
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.grid": True,
    "axes.axisbelow": True,
    "grid.color": GRID,
    "grid.linewidth": 0.8,
    "xtick.color": TEXT_2,
    "ytick.color": TEXT_2,
    "font.size": 10,
    "legend.frameon": False,
    "lines.linewidth": 2,
}

# ---------------------------------------------------------------------------- SQL

SQL_HOUR_DOW = """
SELECT EXTRACT(ISODOW FROM h)::int AS dow, EXTRACT(HOUR FROM h)::int AS hour,
       AVG(pickups)::float8 AS avg_pickups
FROM (
    SELECT hour_ts AT TIME ZONE 'UTC' AS h, SUM(pickups) AS pickups
    FROM zone_hour_demand WHERE service = ANY(%(services)s)
    GROUP BY hour_ts
) t
GROUP BY 1, 2 ORDER BY 1, 2
"""

SQL_CBD_WEEKLY = """
SELECT date_trunc('week', d.hour_ts AT TIME ZONE 'UTC') AS week, z.in_cbd,
       SUM(d.pickups)::bigint AS pickups,
       COUNT(DISTINCT date_trunc('day', d.hour_ts AT TIME ZONE 'UTC'))::int AS days
FROM zone_hour_demand d JOIN zones z ON z.zone_id = d.zone_id
WHERE d.service = ANY(%(services)s)
GROUP BY 1, 2 ORDER BY 1, 2
"""

SQL_TOTALS = """
SELECT service, SUM(pickups)::bigint AS pickups, MIN(hour_ts) AS first_hour,
       MAX(hour_ts) AS last_hour, COUNT(DISTINCT zone_id)::int AS zones
FROM zone_hour_demand WHERE service = ANY(%(services)s)
GROUP BY service ORDER BY service
"""

SQL_DID = (
    "SELECT metric, estimate, std_error, pre_in, pre_out, post_in, post_out FROM congestion_did"
)

SQL_WEATHER = "SELECT factor, metric, estimate, std_error, n FROM weather_effects"

# Latest evaluation per model x horizon.
SQL_FORECAST = """
SELECT DISTINCT ON (model, horizon_h) model, horizon_h, eval_start, mae, mape
FROM forecast_metrics ORDER BY model, horizon_h, eval_start DESC
"""

SQL_PIPELINE = """
SELECT job, COUNT(*)::int AS runs,
       COUNT(*) FILTER (WHERE status = 'failed')::int AS failed,
       COALESCE(SUM(records_in) FILTER (WHERE status = 'success'), 0)::bigint AS records_in,
       COALESCE(SUM(records_out) FILTER (WHERE status = 'success'), 0)::bigint AS records_out,
       COALESCE(SUM(records_dropped) FILTER (WHERE status = 'success'), 0)::bigint
           AS records_dropped
FROM pipeline_runs GROUP BY job ORDER BY job
"""

# ---------------------------------------------------------------------------- math


def effect_unit(metric: str) -> str:
    """Unit of ``estimate`` and ``ci_lo``/``ci_hi``. ``pct`` columns are always percent."""
    if metric.startswith("log_"):
        return "log"
    if metric.startswith("avg_duration_min"):
        return "minutes"
    if metric.startswith("avg_fare"):
        return "dollars"
    return "units"


def percent_effect(df: pd.DataFrame, base_col: str | None = None) -> pd.DataFrame:
    """Add 95% CI and percent effect to rows with ``metric``, ``estimate``, ``std_error``.

    New columns: ``ci_lo``, ``ci_hi`` (estimate units) and ``pct``, ``pct_lo``, ``pct_hi``.

    ``log_*`` metrics: exp(b) - 1. Other metrics: b / ``base_col`` (the pre-period treated mean)
    when ``base_col`` is given, else NaN (no baseline to scale by).
    """
    out = df.copy()
    b = out["estimate"].astype(float)
    se = out["std_error"].astype(float)
    lo, hi = b - Z95 * se, b + Z95 * se
    is_log = out["metric"].str.startswith("log_")
    if base_col is not None and base_col in out:
        base = out[base_col].astype(float).where(lambda s: s != 0)
    else:
        base = pd.Series(np.nan, index=out.index)
    out["ci_lo"], out["ci_hi"] = lo, hi
    out["pct"] = np.where(is_log, np.expm1(b), b / base) * 100
    out["pct_lo"] = np.where(is_log, np.expm1(lo), lo / base) * 100
    out["pct_hi"] = np.where(is_log, np.expm1(hi), hi / base) * 100
    return out


def full_weeks(df: pd.DataFrame) -> pd.DataFrame:
    """Keep weeks with all 7 days present; turn ``in_cbd`` into a readable ``area`` label."""
    out = df[df["days"] >= 7].copy()
    out["week"] = wall_clock(out["week"])
    out["area"] = np.where(out["in_cbd"].astype(bool), "Manhattan CBD", "Rest of NYC")
    return out


# ---------------------------------------------------------------------------- plots


def _save(fig: plt.Figure, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=DPI, bbox_inches="tight")
    plt.close(fig)
    return path


def plot_hour_dow(df: pd.DataFrame, path: Path) -> Path:
    """Heat map: average citywide pickups per hour, hour of day x day of week."""
    grid = (
        df.pivot_table(index="dow", columns="hour", values="avg_pickups")
        .reindex(index=range(1, 8), columns=range(24))
        .astype(float)
    )
    with plt.rc_context(STYLE):
        fig, ax = plt.subplots(figsize=(10, 3.8))
        ax.grid(False)
        im = ax.imshow(grid.to_numpy() / 1000, aspect="auto", cmap="Blues", origin="upper")
        ax.set_xticks(range(0, 24, 2), [f"{h:02d}" for h in range(0, 24, 2)])
        ax.set_yticks(range(7), DAYS)
        ax.set_xlabel("Hour of day (New York time)")
        ax.set_ylabel("Day of week")
        ax.set_title("Taxi and ride-hail pickups by hour and day")
        cbar = fig.colorbar(im, ax=ax, pad=0.01)
        cbar.set_label("Avg pickups per hour (thousands)")
        cbar.outline.set_visible(False)
        return _save(fig, path)


def plot_cbd_weekly(df: pd.DataFrame, path: Path) -> Path:
    """Two panels (CBD, rest of NYC): weekly pickups with the toll start line."""
    weeks = full_weeks(df)
    toll = pd.Timestamp(CONGESTION_PRICING_START)
    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
        for ax, (area, color) in zip(
            axes, (("Manhattan CBD", BLUE), ("Rest of NYC", ORANGE)), strict=True
        ):
            part = weeks[weeks["area"] == area].sort_values("week")
            ax.plot(part["week"], part["pickups"] / 1e6, color=color)
            ax.set_ylabel("Pickups per week (M)")
            ax.set_title(area, loc="left", fontsize=11)
            ax.set_ylim(bottom=0)
            if part["week"].min() <= toll <= part["week"].max() + pd.Timedelta(days=7):
                ax.axvline(toll, color=TEXT_2, linestyle="--", linewidth=1)
                ax.annotate(
                    f"Toll starts {CONGESTION_PRICING_START}",
                    xy=(toll, 0.04),
                    xycoords=("data", "axes fraction"),
                    xytext=(4, 0),
                    textcoords="offset points",
                    color=TEXT_2,
                    fontsize=9,
                )
        axes[-1].set_xlabel("Week starting (Monday)")
        fig.suptitle("Weekly pickups, Manhattan CBD vs. rest of NYC", fontweight="bold")
        fig.tight_layout()
        return _save(fig, path)


def _effect_bars(ax: plt.Axes, df: pd.DataFrame, label_col: str, color_of) -> None:
    """Horizontal point-and-whisker plot of ``pct`` with its 95% CI, one row per frame row."""
    df = df.reset_index(drop=True)
    y = np.arange(len(df))[::-1]
    for yi, (_, row) in zip(y, df.iterrows(), strict=True):
        color = color_of(row)
        ax.errorbar(
            row["pct"],
            yi,
            xerr=[[row["pct"] - row["pct_lo"]], [row["pct_hi"] - row["pct"]]],
            fmt="o",
            color=color,
            ecolor=color,
            elinewidth=2,
            capsize=4,
            markersize=7,
        )
    ax.axvline(0, color=TEXT_2, linewidth=1)
    ax.set_yticks(y, df[label_col])
    ax.grid(axis="y", visible=False)


def plot_did(df: pd.DataFrame, path: Path) -> Path:
    """DiD effect of the toll on CBD zones, percent with 95% CI. Placebo rows in gray."""
    eff = percent_effect(df, base_col="pre_in").dropna(subset=["pct"])
    eff = eff.sort_values(["metric"]).assign(placebo=lambda d: d["metric"].str.endswith("_placebo"))
    eff = pd.concat([eff[~eff["placebo"]], eff[eff["placebo"]]])
    with plt.rc_context(STYLE):
        fig, ax = plt.subplots(figsize=(8, 0.45 * len(eff) + 1.6))
        _effect_bars(ax, eff, "metric", lambda r: GRAY if r["placebo"] else BLUE)
        ax.set_xlabel("Effect on CBD zones vs. rest of NYC (%, 95% CI)")
        ax.set_title("Congestion pricing: difference-in-differences estimates")
        if eff["placebo"].any():
            ax.text(
                1.0,
                -0.12 - 0.3 / max(len(eff), 1),
                "Gray: placebo test on pre-toll data (should be near 0)",
                transform=ax.transAxes,
                ha="right",
                color=TEXT_2,
                fontsize=8,
            )
        return _save(fig, path)


def plot_weather(df: pd.DataFrame, path: Path) -> Path:
    """Weather and holiday effects with 95% CI: pickups in percent, trip time in minutes."""
    eff = percent_effect(df)
    panels = [
        ("log_pickups", "pct", "pct_lo", "pct_hi", "Change in pickups (%)", "Pickups"),
        (
            "avg_duration_min",
            "estimate",
            "ci_lo",
            "ci_hi",
            "Change in avg trip time (minutes)",
            "Trip time",
        ),
    ]
    panels = [p for p in panels if (eff["metric"] == p[0]).any()]
    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(1, len(panels), figsize=(5 * len(panels), 3.2), squeeze=False)
        for ax, (metric, val, lo, hi, xlabel, title) in zip(axes[0], panels, strict=True):
            part = eff[eff["metric"] == metric].sort_values("factor")
            part = part.assign(pct=part[val], pct_lo=part[lo], pct_hi=part[hi])
            _effect_bars(ax, part, "factor", lambda r: BLUE)
            ax.set_xlabel(xlabel)
            ax.set_title(title, loc="left", fontsize=11)
        fig.suptitle("Weather and holiday effects (95% CI)", fontweight="bold")
        fig.tight_layout()
        return _save(fig, path)


def plot_forecast(df: pd.DataFrame, path: Path) -> Path:
    """Forecast MAE and MAPE by horizon, one bar per model."""
    models = sorted(df["model"].unique(), key=lambda m: (m != "gbt", m))
    horizons = sorted(df["horizon_h"].unique())
    colors = {m: c for m, c in zip(models, (BLUE, ORANGE, GRAY, TEXT_2), strict=False)}
    width = 0.8 / max(len(models), 1)
    x = np.arange(len(horizons))
    with plt.rc_context(STYLE):
        fig, axes = plt.subplots(1, 2, figsize=(10, 3.6))
        for ax, col, ylabel, scale in (
            (axes[0], "mae", "MAE (pickups per zone-hour)", 1),
            (axes[1], "mape", "MAPE (%)", 100),
        ):
            for i, model in enumerate(models):
                part = df[df["model"] == model].set_index("horizon_h").reindex(horizons)
                ax.bar(
                    x + (i - (len(models) - 1) / 2) * width,
                    part[col].astype(float) * scale,
                    width=width * 0.92,
                    color=colors.get(model, GRAY),
                    label=model,
                )
            ax.set_xticks(x, [f"{h} h" for h in horizons])
            ax.set_xlabel("Forecast horizon")
            ax.set_ylabel(ylabel)
            ax.grid(axis="x", visible=False)
        handles, labels = axes[0].get_legend_handles_labels()
        fig.legend(handles, labels, loc="lower center", ncol=len(models))
        fig.suptitle("Zone demand forecast error by horizon", fontweight="bold")
        fig.tight_layout(rect=(0, 0.07, 1, 1))
        return _save(fig, path)


def plot_pipeline(df: pd.DataFrame, path: Path) -> Path:
    """Records in and out per pipeline job (successful runs), log scale."""
    df = df.sort_values("records_in")
    y = np.arange(len(df))
    h = 0.38
    with plt.rc_context(STYLE):
        fig, ax = plt.subplots(figsize=(9, 0.5 * len(df) + 1.5))
        for offset, col, color, label in (
            (h / 2, "records_in", BLUE, "Records in"),
            (-h / 2, "records_out", ORANGE, "Records out"),
        ):
            vals = df[col].astype(float).where(lambda s: s > 0)
            ax.barh(y + offset, vals, height=h * 0.92, color=color, label=label)
        ax.set_xscale("log")
        ax.set_yticks(
            y,
            [f"{j} ({r} run{'s' * (r != 1)})" for j, r in zip(df["job"], df["runs"], strict=True)],
        )
        ax.set_xlabel("Records, summed over successful runs (log scale)")
        ax.set_title("Pipeline volumes per job")
        ax.grid(axis="y", visible=False)
        ax.legend(loc="lower right")
        return _save(fig, path)


# ---------------------------------------------------------------------------- results


def _num(v: Any) -> Any:
    if v is None:
        return None
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (float, np.floating)):
        return None if math.isnan(v) else round(float(v), 6)
    return v


def _records(df: pd.DataFrame, cols: list[str]) -> list[dict]:
    return [{c: _num(r[c]) for c in cols} for _, r in df.iterrows()]


def build_results(frames: dict[str, pd.DataFrame]) -> dict:
    """Headline numbers for the report from the fetched frames (missing or empty -> empty)."""

    def get(name: str) -> pd.DataFrame:
        df = frames.get(name)
        return df if df is not None else pd.DataFrame()

    totals = get("totals")
    if totals.empty:
        totals_out: dict[str, Any] = {"pickups": 0, "by_service": {}, "zones": 0}
        date_range: dict[str, Any] = {"start": None, "end": None, "months": 0}
    else:
        first = wall_clock(totals["first_hour"]).min()
        last = wall_clock(totals["last_hour"]).max()
        totals_out = {
            "pickups": int(totals["pickups"].sum()),
            "by_service": {s: int(p) for s, p in zip(totals["service"], totals["pickups"])},
            "zones": int(totals["zones"].max()),
        }
        date_range = {
            "start": first.isoformat(),
            "end": last.isoformat(),
            "months": (last.year - first.year) * 12 + last.month - first.month + 1,
        }

    did = get("congestion_did")
    if not did.empty:
        did = percent_effect(did, base_col="pre_in")
    weather = get("weather_effects")
    if not weather.empty:
        weather = percent_effect(weather)
    for df in (did, weather):
        if not df.empty:
            df["unit"] = df["metric"].map(effect_unit)
    effect_cols = ["unit", "estimate", "std_error", "ci_lo", "ci_hi", "pct", "pct_lo", "pct_hi"]

    forecast = get("forecast_metrics")
    forecast_out = []
    if not forecast.empty:
        base = forecast[forecast["model"] != "gbt"].groupby("horizon_h")["mae"].min()
        for _, r in forecast.sort_values(["horizon_h", "model"]).iterrows():
            row = {c: _num(r[c]) for c in ("model", "horizon_h", "mae", "mape")}
            row["mape_pct"] = _num(r["mape"] * 100) if r["mape"] is not None else None
            if r["model"] == "gbt" and r["horizon_h"] in base.index and base[r["horizon_h"]]:
                row["mae_improvement_pct"] = _num((1 - r["mae"] / base[r["horizon_h"]]) * 100)
            forecast_out.append(row)

    pipeline = get("pipeline_runs")
    return {
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "congestion_pricing_start": CONGESTION_PRICING_START,
        "totals": totals_out,
        "date_range": date_range,
        "congestion_did": [] if did.empty else _records(did, ["metric", *effect_cols]),
        "weather_effects": []
        if weather.empty
        else _records(weather, ["factor", "metric", *effect_cols, "n"]),
        "forecast_metrics": forecast_out,
        "pipeline": []
        if pipeline.empty
        else _records(
            pipeline, ["job", "runs", "failed", "records_in", "records_out", "records_dropped"]
        ),
    }


# ---------------------------------------------------------------------------- driver


@dataclass(frozen=True)
class Figure:
    name: str  # PNG file stem
    frame: str  # key in the fetched frames
    plot: Callable[[pd.DataFrame, Path], Path]


FIGURES = (
    Figure("demand_hour_dow", "hour_dow", plot_hour_dow),
    Figure("cbd_weekly", "cbd_weekly", plot_cbd_weekly),
    Figure("congestion_did", "congestion_did", plot_did),
    Figure("weather_effects", "weather_effects", plot_weather),
    Figure("forecast_error", "forecast_metrics", plot_forecast),
    Figure("pipeline_volumes", "pipeline_runs", plot_pipeline),
)


def fetch_frames(q: QueryFn = query) -> dict[str, pd.DataFrame]:
    """Run every aggregate query once. Keys match ``Figure.frame`` plus ``totals``."""
    services = {"services": list(SERVICES)}
    return {
        "totals": q(SQL_TOTALS, services),
        "hour_dow": q(SQL_HOUR_DOW, services),
        "cbd_weekly": q(SQL_CBD_WEEKLY, services),
        "congestion_did": q(SQL_DID),
        "weather_effects": q(SQL_WEATHER),
        "forecast_metrics": q(SQL_FORECAST),
        "pipeline_runs": q(SQL_PIPELINE),
    }


def write_figures(frames: dict[str, pd.DataFrame], out: Path) -> list[Path]:
    """Write one PNG per figure with data. Skip (and log) figures whose frame is empty."""
    written = []
    for fig in FIGURES:
        df = frames.get(fig.frame)
        if df is None or df.empty:
            log.info("skip %s: %s is empty", fig.name, fig.frame)
            continue
        path = fig.plot(df, Path(out) / f"{fig.name}.png")
        log.info("wrote %s", path)
        written.append(path)
    return written


def run(out: Path, results: Path, q: QueryFn = query) -> tuple[list[Path], dict]:
    frames = fetch_frames(q)
    written = write_figures(frames, out)
    summary = build_results(frames)
    results.parent.mkdir(parents=True, exist_ok=True)
    results.write_text(json.dumps(summary, indent=2) + "\n")
    log.info("wrote %s", results)
    return written, summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Write report figures and results.json.")
    parser.add_argument("--out", type=Path, default=Path("docs/report/figures"))
    parser.add_argument("--results", type=Path, default=None, help="default: <out>/../results.json")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    run(args.out, args.results or args.out.parent / "results.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
