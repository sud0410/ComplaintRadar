"""Response alerts: does a company leave complaints open longer than its peers?

The data has no "date company responded" field (Phase 1), so the metric is:
  open share at age N = share of a cohort (complaints sent in one week) still
  "In progress" N days after being sent to the company.
In production this comes from complaint_status_history, which only exists from the
pipeline's start, so these alerts are forward-only and never backtested.

Comparison is against the *same cohort* of other companies in the same product
(leave-one-out), so age and seasonality cancel out. Significance uses a
two-proportion z-test; small cohorts are skipped.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

import numpy as np
import pandas as pd


@dataclass(frozen=True)
class ResponseParams:
    age_days: int = 30
    min_cohort: int = 30
    min_diff: float = 0.20
    z_threshold: float = 4.0
    model_version: str = "response-v1"


def score_response(cohorts: pd.DataFrame, params: ResponseParams = ResponseParams()) -> pd.DataFrame:
    """`cohorts`: cohort_week, company, product_group, n_observable, n_open_at_age."""
    df = cohorts.copy()
    key = ["cohort_week", "product_group"]
    tot = df.groupby(key)[["n_observable", "n_open_at_age"]].transform("sum")
    peer_n = tot["n_observable"] - df["n_observable"]
    peer_open = tot["n_open_at_age"] - df["n_open_at_age"]
    df["open_share"] = df["n_open_at_age"] / df["n_observable"].where(df["n_observable"] > 0)
    df["peer_open_share"] = peer_open / peer_n.where(peer_n > 0)
    pooled = (df["n_open_at_age"] + peer_open) / (df["n_observable"] + peer_n)
    se = np.sqrt(pooled * (1 - pooled) * (1 / df["n_observable"] + 1 / peer_n.where(peer_n > 0)))
    df["z"] = (df["open_share"] - df["peer_open_share"]) / se.where(se > 0)
    df["peer_n"] = peer_n
    return df


def response_reason(r: pd.Series, age_days: int) -> str:
    week = pd.Timestamp(r["cohort_week"]).strftime("%d %b %Y")
    return (
        f"{r['open_share']:.0%} of {int(r['n_observable']):,} complaints sent to {r['company']} "
        f"({r['product_group']}) in the week of {week} were still open {age_days} days later, against "
        f"{r['peer_open_share']:.0%} for other companies in the same product and week. z-score {r['z']:.1f}. "
        "A prompt to investigate, not proof of wrongdoing."
    )


def flag_response(scored: pd.DataFrame, params: ResponseParams = ResponseParams()) -> pd.DataFrame:
    m = (
        (scored["n_observable"] >= params.min_cohort)
        & (scored["peer_n"] >= params.min_cohort)
        & ((scored["open_share"] - scored["peer_open_share"]) >= params.min_diff)
        & (scored["z"] >= params.z_threshold)
    )
    out = scored.loc[m].copy()
    out["alert_type"] = "response"
    out["score"] = out["z"].round(2)
    out["reason"] = [response_reason(r, params.age_days) for _, r in out.iterrows()]
    out["model_version"] = params.model_version
    out["params"] = str(asdict(params))
    return out.sort_values("score", ascending=False).reset_index(drop=True)
