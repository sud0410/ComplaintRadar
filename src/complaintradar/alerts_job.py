"""Weekly scoring against BigQuery: read aggregates, score in Python, upsert fact_alert.

Scoring stays in Python (detection/) rather than SQL so there is exactly one
implementation: the backtest runs the same functions on the local bulk-file aggregate.
The inputs are small (one row per company+product+week), so reading them is cheap.
"""

from __future__ import annotations

import json
from datetime import date, timedelta
from typing import Any

import pandas as pd

from complaintradar.bq import run_query
from complaintradar.config import GB, Settings
from complaintradar.detection.response import ResponseParams, flag_response, score_response
from complaintradar.detection.volume import VolumeParams, flag_volume, last_complete_week, score_volume
from complaintradar.logs import get_logger
from complaintradar.sqlrender import render

log = get_logger(__name__)

# Chosen on the 2013-2019 tune period (results/backtest/report.md).
PRODUCTION_VOLUME_PARAMS = VolumeParams(z_threshold=4.0, min_volume=20, min_ratio=1.5)
PRODUCTION_RESPONSE_PARAMS = ResponseParams(age_days=30)

ALERT_COLUMNS = [
    "week_start",
    "company",
    "product_group",
    "alert_type",
    "observed",
    "baseline_median",
    "baseline_mad",
    "expected",
    "product_trend_ratio",
    "score",
    "reason",
    "model_version",
    "params",
]


def _df(client: Any, settings: Settings, sql: str, params: list[Any]) -> pd.DataFrame:
    job = run_query(
        client, sql, params=params, max_bytes_billed=2 * GB, labels={"step": "alerts"}, settings=settings
    )
    return job.result().to_dataframe()


def fetch_weekly_agg(client: Any, settings: Settings, score_week: date, weeks: int) -> pd.DataFrame:
    from google.cloud import bigquery

    m = settings.dataset("marts")
    sql = f"""
      SELECT a.week_start, c.company, p.product_group, a.n_complaints
      FROM `{m}.agg_company_product_week` a
      JOIN `{m}.dim_company` c USING (company_id)
      JOIN `{m}.dim_product` p USING (product_id)
      WHERE a.week_start BETWEEN DATE_SUB(@w, INTERVAL @weeks WEEK) AND @w"""
    return _df(
        client,
        settings,
        sql,
        [
            bigquery.ScalarQueryParameter("w", "DATE", score_week),
            bigquery.ScalarQueryParameter("weeks", "INT64", weeks),
        ],
    )


def fetch_response_cohorts(client: Any, settings: Settings, cohort_week: date, age_days: int) -> pd.DataFrame:
    from google.cloud import bigquery

    m = settings.dataset("marts")
    sql = f"""
      SELECT r.cohort_week, c.company, p.product_group, r.n_observable, r.n_open_at_age
      FROM `{m}.agg_response_cohort_week` r
      JOIN `{m}.dim_company` c USING (company_id)
      JOIN `{m}.dim_product` p USING (product_id)
      WHERE r.cohort_week = @w AND r.age_days = @age"""
    return _df(
        client,
        settings,
        sql,
        [
            bigquery.ScalarQueryParameter("w", "DATE", cohort_week),
            bigquery.ScalarQueryParameter("age", "INT64", age_days),
        ],
    )


def volume_alerts_for_week(agg: pd.DataFrame, score_week: date, params: VolumeParams) -> pd.DataFrame:
    scored = score_volume(agg, params)
    if scored.empty:
        return scored
    return flag_volume(scored[scored["week_start"] == pd.Timestamp(score_week)], params)


def to_alert_rows(volume: pd.DataFrame, response: pd.DataFrame) -> pd.DataFrame:
    frames = []
    if not volume.empty:
        frames.append(volume.assign(week_start=pd.to_datetime(volume["week_start"]).dt.date))
    if not response.empty:
        frames.append(
            response.assign(
                week_start=pd.to_datetime(response["cohort_week"]).dt.date,
                observed=response["open_share"],
                expected=response["peer_open_share"],
                baseline_median=None,
                baseline_mad=None,
                product_trend_ratio=None,
            )
        )
    if not frames:
        return pd.DataFrame(columns=ALERT_COLUMNS)
    out = pd.concat(frames, ignore_index=True).reindex(columns=ALERT_COLUMNS)
    out["params"] = out["params"].map(lambda p: json.dumps({"params": p}))
    return out


def write_alerts(client: Any, settings: Settings, alerts: pd.DataFrame, batch: str) -> int:
    if alerts.empty:
        return 0
    from google.cloud import bigquery

    table = f"_alerts_{batch}"
    client.load_table_from_dataframe(
        alerts,
        f"{settings.dataset('marts')}.{table}",
        job_config=bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE"),
    ).result()
    run_query(
        client,
        render("marts/upsert_alerts.sql", settings, load_table=table),
        max_bytes_billed=1 * GB,
        labels={"step": "alerts"},
        settings=settings,
    )
    client.delete_table(f"{settings.dataset('marts')}.{table}", not_found_ok=True)
    return len(alerts)


def run_weekly(client: Any, settings: Settings, run_date: date) -> pd.DataFrame:
    """Score the latest complete week (volume) and the latest cohort old enough (response)."""
    from google.cloud import bigquery

    score_week = last_complete_week(run_date, settings.completeness_lag_days)
    vp, rp = PRODUCTION_VOLUME_PARAMS, PRODUCTION_RESPONSE_PARAMS
    agg = fetch_weekly_agg(client, settings, score_week, vp.baseline_weeks + 1)
    volume = volume_alerts_for_week(agg, score_week, vp)

    run_query(
        client,
        render("marts/response_cohorts.sql", settings),
        params=[
            bigquery.ScalarQueryParameter("run_date", "DATE", run_date),
            bigquery.ScalarQueryParameter("age_days", "INT64", rp.age_days),
        ],
        max_bytes_billed=5 * GB,
        labels={"step": "response_cohorts"},
        settings=settings,
    )
    cohort_week = last_complete_week(run_date, rp.age_days)
    cohorts = fetch_response_cohorts(client, settings, cohort_week, rp.age_days)
    response = flag_response(score_response(cohorts, rp), rp) if not cohorts.empty else pd.DataFrame()

    alerts = to_alert_rows(volume, response)
    n = write_alerts(client, settings, alerts, score_week.strftime("%Y%m%d"))
    log.info(
        "weekly alerts written",
        extra={
            "score_week": score_week.isoformat(),
            "alerts": n,
            "volume": len(volume),
            "response": len(response),
        },
    )
    return alerts


def week_range(week_start: date) -> tuple[date, date]:
    return week_start, week_start + timedelta(days=6)
