"""Manual smoke test for the local stack: package import, settings, and a free BigQuery dry run.

Trigger it once after `make up`. The dry run returns bytes that *would* be scanned
and bills nothing, so it proves credentials work without touching the quota.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task

from complaintradar.orchestration import DEFAULT_TASK_ARGS


@dag(
    dag_id="smoke_config",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=DEFAULT_TASK_ARGS,
    tags=["ops", "smoke"],
    doc_md=__doc__,
)
def smoke_config() -> None:
    @task(execution_timeout=timedelta(minutes=2))
    def show_settings() -> dict[str, object]:
        from complaintradar.config import get_settings

        s = get_settings()
        # Non-secret settings only.
        return {
            "project": s.gcp_project_id,
            "location": s.bq_location,
            "datasets": [s.dataset(x) for x in ("raw", "staging", "marts", "ops")]
            if s.gcp_project_id
            else [],
            "max_bytes_billed": s.bq_max_bytes_billed,
            "reload_window_days": s.reload_window_days,
            "completeness_lag_days": s.completeness_lag_days,
        }

    @task(execution_timeout=timedelta(minutes=5))
    def bigquery_dry_run(_: dict[str, object]) -> int:
        from complaintradar.bq import build_job_config, make_client

        client = make_client()
        job = client.query("SELECT 1 AS ok", job_config=build_job_config(dry_run=True))
        return int(job.total_bytes_processed or 0)

    bigquery_dry_run(show_settings())


smoke_config()
