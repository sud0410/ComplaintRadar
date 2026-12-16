"""Weekly: score the latest complete week, write alerts, write the plain-English summary.

A week is scored only once it is CR_COMPLETENESS_LAG_DAYS (default 21) days old, because
complaints are published up to ~15 days after receipt and counts settle at ~21 days.
Re-running is safe: alerts MERGE on a deterministic id; the summary row is replaced.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Any

from airflow.sdk import dag, get_current_context, task

from complaintradar.orchestration import DEFAULT_TASK_ARGS


@dag(
    dag_id="weekly_alerts",
    schedule="0 9 * * 2",  # Tuesday, after Monday's daily run has landed
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_TASK_ARGS,
    tags=["complaints", "alerts", "weekly"],
    doc_md=__doc__,
)
def weekly_alerts() -> None:
    @task(execution_timeout=timedelta(minutes=30))
    def score_and_summarise() -> dict[str, Any]:
        from complaintradar.pipeline import weekly_alerts_and_summary

        return weekly_alerts_and_summary(date.fromisoformat(get_current_context()["ds"]))

    score_and_summarise()


weekly_alerts()
