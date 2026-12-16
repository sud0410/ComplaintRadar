"""Daily load: extract -> validate -> load raw -> MERGE -> quality gate -> marts.

Each run reloads a trailing window (CR_RELOAD_WINDOW_DAYS, default 90) from the CFPB API,
so late-published and changed complaints are picked up. Re-running a date is safe:
the same batch_id overwrites the same files, and the ingest transaction only appends
rows whose hash is new.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.bases.operator import chain

from complaintradar.operators.dq import DataQualityOperator
from complaintradar.orchestration import DEFAULT_TASK_ARGS


def _run_date() -> date:
    return date.fromisoformat(get_current_context()["ds"])


def _batch_id() -> str:
    return f"api_{get_current_context()['ds_nodash']}"


@dag(
    dag_id="daily_complaints",
    schedule="0 6 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,  # windows overlap; two runs at once would race on the same rows
    default_args=DEFAULT_TASK_ARGS,
    tags=["complaints", "daily"],
    doc_md=__doc__,
)
def daily_complaints() -> None:
    @task(execution_timeout=timedelta(minutes=10))
    def setup() -> None:
        from complaintradar.pipeline import setup as _setup

        _setup()

    @task(execution_timeout=timedelta(minutes=60))
    def extract() -> dict[str, Any]:
        from complaintradar.pipeline import extract_daily

        started = datetime.now(UTC).isoformat()
        return {**extract_daily(_run_date(), _batch_id()), "started_at": started}

    @task(execution_timeout=timedelta(minutes=2))
    def validate(ex: dict[str, Any]) -> dict[str, Any]:
        from airflow.sdk.exceptions import AirflowFailException

        from complaintradar.pipeline import QuarantineThresholdError, validate_extract

        try:
            return validate_extract(ex)
        except QuarantineThresholdError as exc:  # a bad extract will not fix itself: fail without retry
            raise AirflowFailException(str(exc)) from exc

    @task(execution_timeout=timedelta(minutes=30))
    def load_and_merge(ex: dict[str, Any]) -> dict[str, Any]:
        from complaintradar.pipeline import load_and_ingest_daily

        return {**ex, **load_and_ingest_daily(ex, _batch_id(), _run_date())}

    staging_gate = DataQualityOperator(task_id="quality_gate_staging", tables=["staging.complaints"])

    @task(execution_timeout=timedelta(minutes=30))
    def build_marts(res: dict[str, Any]) -> dict[str, Any]:
        from complaintradar.pipeline import refresh_marts

        refresh_marts(_run_date(), date.fromisoformat(res["start"]))
        return res

    marts_gate = DataQualityOperator(
        task_id="quality_gate_marts", tables=["marts.fact_complaint", "marts.agg_company_product_week"]
    )

    @task(execution_timeout=timedelta(minutes=10))
    def snapshot_arrivals() -> None:
        from complaintradar.pipeline import arrival_snapshot

        arrival_snapshot(_run_date())

    @task(execution_timeout=timedelta(minutes=5))
    def record_run(res: dict[str, Any]) -> None:
        from complaintradar.pipeline import log_run

        ctx = get_current_context()
        log_run(
            "daily_complaints",
            ctx["run_id"],
            _run_date(),
            _batch_id(),
            "success",
            datetime.fromisoformat(res["started_at"]),
            counts=res,
            details={"window": [res["start"], res["end"]], "quarantine_share": res.get("quarantine_share")},
        )

    ex = extract()
    merged = load_and_merge(validate(ex))
    marts = build_marts(merged)
    chain(setup(), ex)
    chain(merged, staging_gate, marts, marts_gate, snapshot_arrivals(), record_run(marts))


daily_complaints()
