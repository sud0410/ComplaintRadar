"""Volume alerts: is this company+product's weekly count abnormally high for *it*?

Method (explainable on purpose):
  baseline  = median of the pair's previous 26 weekly counts (weeks before its first
              complaint are ignored, weeks after it with no complaints count as 0)
  spread    = MAD of the same window, x 1.4826 so it estimates a standard deviation
  product   = leave-one-out product-wide trend: complaints about *other* companies in
              the same product this week / their own 26-week median. An industry-wide
              rise raises everyone's expected count, so it does not flag everyone.
              Leave-one-out stops a dominant company (e.g. a credit bureau) from
              masking its own spike.
  expected  = baseline x product
  scale     = max(MAD-based spread x product, sqrt(expected)); the sqrt floor is a
              Poisson-style spread so zero MAD (flat series) does not divide by zero
              or turn a +1 change into an infinite score.
  robust z  = (observed - expected) / scale
Flag when observed >= min_volume, history >= min_history_weeks, z >= z_threshold and
observed >= min_ratio x expected (guards huge, stable series where tiny relative moves
give large z).
"""

from __future__ import annotations

import warnings
from dataclasses import asdict, dataclass
from datetime import date, timedelta

import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view

MAD_TO_SD = 1.4826


@dataclass(frozen=True)
class VolumeParams:
    baseline_weeks: int = 26
    min_history_weeks: int = 13
    min_volume: int = 20
    z_threshold: float = 4.0
    min_ratio: float = 1.5
    product_adjust: bool = True
    model_version: str = "volume-v1"


def last_complete_week(as_of: date, completeness_lag_days: int) -> date:
    """Latest Monday whose week (Mon-Sun) ended at least `completeness_lag_days` before as_of."""
    last_day = as_of - timedelta(days=completeness_lag_days)
    sunday = last_day - timedelta(days=(last_day.weekday() + 1) % 7)
    return sunday - timedelta(days=6)


def _window_stats(x: np.ndarray, b: int) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Median, MAD and non-NaN count of the previous `b` columns, for every column."""
    pad = np.full((x.shape[0], b), np.nan)
    win = sliding_window_view(np.concatenate([pad, x], axis=1), b, axis=1)[:, : x.shape[1], :]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)  # all-NaN windows -> NaN, handled below
        med = np.nanmedian(win, axis=2)
        mad = np.nanmedian(np.abs(win - med[..., None]), axis=2)
    hist = np.sum(~np.isnan(win), axis=2)
    return med, mad, hist


def score_volume(
    agg: pd.DataFrame,
    params: VolumeParams = VolumeParams(),
    *,
    candidate_min_volume: int | None = None,
    chunk: int = 400,
) -> pd.DataFrame:
    """Score every (week, company, product_group) of candidate pairs.

    `agg` needs week_start, company, product_group, n_complaints. Candidates are pairs
    whose weekly count ever reaches `candidate_min_volume` (default params.min_volume):
    no other pair can ever pass the volume threshold, so skipping them changes nothing.
    """
    cmv = params.min_volume if candidate_min_volume is None else candidate_min_volume
    b = params.baseline_weeks
    df = agg.groupby(["week_start", "company", "product_group"], as_index=False)["n_complaints"].sum()
    df["week_start"] = pd.to_datetime(df["week_start"])
    weeks = pd.date_range(df["week_start"].min(), df["week_start"].max(), freq="7D")
    widx = {w: i for i, w in enumerate(weeks)}
    n_w = len(weeks)

    totals = df.pivot_table(index="product_group", columns="week_start", values="n_complaints", aggfunc="sum")
    totals = totals.reindex(columns=weeks, fill_value=0).fillna(0)

    peak = df.groupby(["company", "product_group"])["n_complaints"].max()
    pairs = peak[peak >= cmv].index.tolist()
    df = df.set_index(["company", "product_group"]).loc[pairs].reset_index() if pairs else df.iloc[0:0]

    out: list[pd.DataFrame] = []
    grouped = dict(tuple(df.groupby(["company", "product_group"])))
    for start in range(0, len(pairs), chunk):
        block = pairs[start : start + chunk]
        x = np.full((len(block), n_w), np.nan)
        for i, key in enumerate(block):
            g = grouped[key]
            cols = g["week_start"].map(widx).to_numpy()
            x[i, cols.min() :] = 0.0
            x[i, cols] = g["n_complaints"].to_numpy(dtype=float)
        med, mad, hist = _window_stats(x, b)

        prod = totals.loc[[p for _, p in block]].to_numpy(dtype=float)
        other = prod - np.nan_to_num(x)
        if params.product_adjust:
            o_med, _, _ = _window_stats(other, b)
            ratio = np.where(o_med > 0, other / np.where(o_med > 0, o_med, 1.0), 1.0)
        else:
            ratio = np.ones_like(x)

        expected = med * ratio
        scale = np.maximum(MAD_TO_SD * mad * ratio, np.sqrt(np.maximum(expected, 1.0)))
        z = (x - expected) / scale

        r, c = np.nonzero(~np.isnan(x) & (hist > 0))
        out.append(
            pd.DataFrame(
                {
                    "week_start": weeks[c],
                    "company": [block[i][0] for i in r],
                    "product_group": [block[i][1] for i in r],
                    "observed": x[r, c].astype(int),
                    "baseline_median": med[r, c],
                    "baseline_mad": mad[r, c],
                    "history_weeks": hist[r, c],
                    "product_trend_ratio": ratio[r, c],
                    "expected": expected[r, c],
                    "robust_z": z[r, c],
                }
            )
        )
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def volume_reason(row: pd.Series) -> str:
    obs, exp, med, ratio = (
        int(row["observed"]),
        row["expected"],
        row["baseline_median"],
        row["product_trend_ratio"],
    )
    week = pd.Timestamp(row["week_start"]).strftime("%d %b %Y")
    times = f"{obs / exp:.1f}x the expected {exp:,.0f}" if exp >= 0.5 else "when almost none were expected"
    text = (
        f"{obs:,} complaints about {row['company']} ({row['product_group']}) in the week of {week}, "
        f"{times}. The expected figure is its own 26-week median of {med:,.0f}"
    )
    if abs(ratio - 1) >= 0.05:
        text += f", adjusted for a {ratio - 1:+.0%} change in complaints about other {row['product_group']} companies"
    return text + f". Robust z-score {row['robust_z']:.1f}. A prompt to investigate, not proof of wrongdoing."


def flag_volume(scored: pd.DataFrame, params: VolumeParams = VolumeParams()) -> pd.DataFrame:
    if scored.empty:
        return scored.assign(alert_type=[], score=[], reason=[], model_version=[], params=[])
    m = (
        (scored["observed"] >= params.min_volume)
        & (scored["history_weeks"] >= params.min_history_weeks)
        & (scored["robust_z"] >= params.z_threshold)
        & (scored["observed"] >= params.min_ratio * scored["expected"])
    )
    alerts = scored.loc[m].copy()
    alerts["alert_type"] = "volume"
    alerts["score"] = alerts["robust_z"].round(2)
    alerts["reason"] = [volume_reason(r) for _, r in alerts.iterrows()]
    alerts["model_version"] = params.model_version
    alerts["params"] = str(asdict(params))
    return alerts.sort_values(["week_start", "score"], ascending=[True, False]).reset_index(drop=True)
