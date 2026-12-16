"""Backtest volume alerts against past CFPB enforcement actions.

Assumptions (stated in the report):
  * Publication delay: a week's complaints are treated as visible 15 days after the
    week ends, so an alert for week W is dated W_end + 15 days. The current file only
    holds final counts, so this approximates what was published at the time.
  * Only volume alerts are backtested. The file shows final statuses only, so a
    response-time backtest would use future data.
  * An action is "detected" if an alert for the same company and one of its product
    groups is dated within the 365 days before the action's filing date.
  * Enforcement actions are an imperfect ground truth: many problems never lead to an
    action, and many actions concern conduct consumers never complain about.
"""

from __future__ import annotations

import csv
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date
from pathlib import Path

import pandas as pd


@dataclass(frozen=True)
class BacktestConfig:
    publication_delay_days: int = 15
    lookback_days: int = 365
    tune_start: date = date(2013, 1, 1)
    tune_end: date = date(2019, 12, 31)
    test_start: date = date(2020, 1, 1)
    test_end: date = date(2025, 6, 30)
    alert_budget_per_week: float = 20.0


def load_actions(path: Path) -> pd.DataFrame:
    with path.open(newline="") as f:
        rows = list(csv.DictReader(f))
    df = pd.DataFrame(rows)
    df["action_date"] = pd.to_datetime(df["action_date"])
    df["product_groups"] = df["product_groups"].str.split(";")
    return df


def with_alert_date(alerts: pd.DataFrame, delay_days: int) -> pd.DataFrame:
    out = alerts.copy()
    out["alert_date"] = pd.to_datetime(out["week_start"]) + pd.Timedelta(days=6 + delay_days)
    return out


def wow_alerts(agg: pd.DataFrame, min_volume: int, ratio: float) -> pd.DataFrame:
    """Naive baseline: flag when this week >= min_volume and >= ratio x last week."""
    df = agg.groupby(["company", "product_group", "week_start"], as_index=False)["n_complaints"].sum()
    df = df.sort_values(["company", "product_group", "week_start"])
    prev_week = df.groupby(["company", "product_group"])["week_start"].shift(1)
    prev_n = df.groupby(["company", "product_group"])["n_complaints"].shift(1)
    consecutive = prev_week == df["week_start"] - pd.Timedelta(days=7)
    df["prev"] = prev_n.where(consecutive, 0).fillna(0)
    m = (df["n_complaints"] >= min_volume) & (df["n_complaints"] >= ratio * df["prev"])
    return df.loc[m, ["week_start", "company", "product_group"]].assign(score=1.0)


def match_actions(alerts: pd.DataFrame, actions: pd.DataFrame, cfg: BacktestConfig) -> pd.DataFrame:
    """One row per action: detected?, first alert date, lead time."""
    rows = []
    lookback = pd.Timedelta(days=cfg.lookback_days)
    for a in actions.itertuples():
        hit = alerts[
            (alerts["company"] == a.company)
            & (alerts["product_group"].isin(a.product_groups))
            & (alerts["alert_date"] < a.action_date)
            & (alerts["alert_date"] >= a.action_date - lookback)
        ]
        first = hit["alert_date"].min() if len(hit) else pd.NaT
        rows.append(
            {
                "action_date": a.action_date.date(),
                "company": a.company,
                "product_groups": ";".join(a.product_groups),
                "split": a.split,
                "detected": bool(len(hit)),
                "n_alerts_in_window": len(hit),
                "first_alert_date": first.date() if len(hit) else None,
                "lead_days": (a.action_date - first).days if len(hit) else None,
                "url": a.url,
            }
        )
    return pd.DataFrame(rows)


def chance_detection_rate(
    alerts: pd.DataFrame, actions: pd.DataFrame, start: date, end: date, cfg: BacktestConfig
) -> float | None:
    """Detection rate expected by luck: for each action's pair, the share of weekly end
    dates in the period whose preceding lookback window contains an alert for that pair.
    A detector that fires on a big company every few weeks scores high here, which is
    what makes a raw detection rate misleading."""
    ends = pd.date_range(pd.Timestamp(start), pd.Timestamp(end), freq="7D")
    if actions.empty or len(ends) == 0:
        return None
    lookback = pd.Timedelta(days=cfg.lookback_days)
    rates = []
    for a in actions.itertuples():
        d = (
            alerts.loc[
                (alerts["company"] == a.company) & alerts["product_group"].isin(a.product_groups),
                "alert_date",
            ]
            .sort_values()
            .to_numpy()
        )
        lo = d.searchsorted((ends - lookback).to_numpy(), side="left")
        hi = d.searchsorted(ends.to_numpy(), side="left")
        rates.append(float(((hi - lo) > 0).mean()))
    return round(sum(rates) / len(rates), 3)


def period_metrics(
    alerts: pd.DataFrame,
    actions: pd.DataFrame,
    split: str,
    start: date,
    end: date,
    cfg: BacktestConfig,
) -> dict[str, float | int | None]:
    per_action = match_actions(alerts, actions[actions["split"] == split], cfg)
    in_period = alerts[
        (alerts["alert_date"] >= pd.Timestamp(start)) & (alerts["alert_date"] <= pd.Timestamp(end))
    ]
    weeks = ((pd.Timestamp(end) - pd.Timestamp(start)).days + 1) / 7
    # an alert "matches" if any listed action (either split) for its pair follows within the lookback
    followed = pd.Series(False, index=in_period.index)
    lookback = pd.Timedelta(days=cfg.lookback_days)
    for a in actions.itertuples():
        followed |= (
            (in_period["company"] == a.company)
            & in_period["product_group"].isin(a.product_groups)
            & (in_period["alert_date"] < a.action_date)
            & (in_period["alert_date"] >= a.action_date - lookback)
        )
    leads = per_action["lead_days"].dropna()
    return {
        "actions": len(per_action),
        "detected": int(per_action["detected"].sum()),
        "detection_rate": round(per_action["detected"].mean(), 3) if len(per_action) else None,
        "chance_detection_rate": chance_detection_rate(
            alerts, actions[actions["split"] == split], start, end, cfg
        ),
        "median_lead_days": float(leads.median()) if len(leads) else None,
        "alerts": len(in_period),
        "alerts_per_week": round(len(in_period) / weeks, 2),
        "alerts_without_listed_action": int((~followed).sum()),
        "share_alerts_without_listed_action": round(float((~followed).mean()), 4) if len(in_period) else None,
    }


def pick_best(grid: pd.DataFrame, budget: float) -> pd.Series:
    """Highest tune-period detection rate within the alert budget; ties -> fewer alerts."""
    ok = grid[grid["tune_alerts_per_week"] <= budget]
    if ok.empty:
        ok = grid.nsmallest(1, "tune_alerts_per_week")
    return ok.sort_values(["tune_detection_rate", "tune_alerts_per_week"], ascending=[False, True]).iloc[0]


def grid_rows(configs: Iterable[dict[str, float]]) -> list[dict[str, float]]:
    return list(configs)
