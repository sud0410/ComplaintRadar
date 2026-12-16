"""Run DQ rules against BigQuery and record results in ops.dq_results."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from complaintradar.bq import run_query
from complaintradar.config import GB, Settings
from complaintradar.dq.rules import DQResult, Rule, evaluate, render_sql
from complaintradar.logs import get_logger

log = get_logger(__name__)


def query_params(sql: str, rule: Rule, run_date: date, window_start: date) -> list[Any]:
    """Only pass the parameters the rendered SQL actually references."""
    from google.cloud import bigquery

    params: list[Any] = []
    if "@run_date" in sql:
        params.append(bigquery.ScalarQueryParameter("run_date", "DATE", run_date))
    if "@window_start" in sql:
        params.append(bigquery.ScalarQueryParameter("window_start", "DATE", window_start))
    if "@accepted" in sql:
        params.append(bigquery.ArrayQueryParameter("accepted", "STRING", list(rule.values)))
    return params


def run_rules(
    client: Any,
    rules: list[Rule],
    settings: Settings,
    *,
    run_date: date,
    window_start: date,
    max_bytes_per_rule: int = 2 * GB,
) -> list[DQResult]:
    results = []
    for rule in rules:
        sql = render_sql(rule, settings)
        job = run_query(
            client,
            sql,
            params=query_params(sql, rule, run_date, window_start),
            max_bytes_billed=max_bytes_per_rule,
            labels={"step": "dq"},
            settings=settings,
        )
        row = next(iter(job.result()))
        res = evaluate(rule, row["observed"], int(row["n"]))
        (log.info if res.passed else log.warning)(
            "dq rule",
            extra={"rule_id": rule.id, "status": res.status, "observed": res.observed, "max": rule.max},
        )
        results.append(res)
    return results


def result_rows(run_id: str, results: list[DQResult]) -> list[dict[str, Any]]:
    now = datetime.now(UTC).isoformat()
    return [
        {
            "run_id": run_id,
            "rule_id": r.rule.id,
            "table_name": r.rule.table,
            "rule_type": r.rule.type,
            "severity": r.rule.severity,
            "status": r.status,
            "observed": r.observed,
            "threshold": r.rule.max,
            "message": r.message,
            "checked_at": now,
        }
        for r in results
    ]


def write_results(client: Any, settings: Settings, run_id: str, results: list[DQResult]) -> None:
    errors = client.insert_rows_json(f"{settings.dataset('ops')}.dq_results", result_rows(run_id, results))
    if errors:
        raise RuntimeError(f"could not write dq_results: {errors}")
