"""Manual, resumable backfill from the CFPB bulk file.

Trigger with params:
  max_months: months to load in this run, oldest first. Default 1: the storage gate.
              Load one month, check the storage_report task, then run again with 0 (= all).
Months already recorded in ops.backfill_progress are skipped, so a failed or cancelled
run resumes where it stopped. Months load one at a time (each is one MERGE that prunes to
its own partition) to keep slot usage and partition modifications per job low.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task

from complaintradar.orchestration import DEFAULT_TASK_ARGS


@dag(
    dag_id="backfill_complaints",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_TASK_ARGS,
    params={"max_months": Param(1, type="integer", minimum=0, description="0 = all remaining months")},
    tags=["complaints", "backfill"],
    doc_md=__doc__,
)
def backfill_complaints() -> None:
    @task(execution_timeout=timedelta(minutes=10))
    def setup() -> None:
        from complaintradar.pipeline import setup as _setup

        _setup()

    @task(execution_timeout=timedelta(hours=2))
    def prepare_bulk() -> list[str]:
        from complaintradar.pipeline import prepare_bulk as _prepare

        return _prepare()

    @task(execution_timeout=timedelta(minutes=5))
    def plan(all_months: list[str]) -> list[str]:
        from complaintradar.pipeline import loaded_months, months_to_load

        return months_to_load(all_months, loaded_months(), int(get_current_context()["params"]["max_months"]))

    @task(max_active_tis_per_dagrun=1, execution_timeout=timedelta(minutes=30))
    def load_month(month: str) -> dict[str, int]:
        from complaintradar.pipeline import backfill_month

        return backfill_month(month).__dict__

    @task(trigger_rule="all_done", execution_timeout=timedelta(minutes=5))
    def storage_report(_: list[dict[str, int]]) -> list[dict[str, object]]:
        from complaintradar.pipeline import storage_report as _report

        return _report()

    @task(execution_timeout=timedelta(minutes=60))
    def build_marts(_: list[dict[str, object]]) -> None:
        from complaintradar.pipeline import FIRST_MONTH, refresh_marts

        refresh_marts(date.fromisoformat(get_current_context()["ds"]), FIRST_MONTH)

    months = plan(prepare_bulk())
    setup() >> months
    loaded = load_month.expand(month=months)
    build_marts(storage_report(loaded))


backfill_complaints()
