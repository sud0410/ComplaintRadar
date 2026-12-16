"""Custom Airflow operator: run YAML SQL data-quality rules, written from scratch.

    gate = DataQualityOperator(task_id="quality_gate", tables=["staging.complaints"])

* `error` rules that fail raise AirflowFailException: the DAG stops before marts and
  the task is NOT retried (retrying cannot fix bad data; it would only re-bill the scans).
* `warn` rules are logged and stored in ops.dq_results; the DAG continues.
* Every rule's query carries maximum_bytes_billed (via complaintradar.bq.run_query).
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, timedelta
from typing import Any

from airflow.sdk import BaseOperator
from airflow.sdk.exceptions import AirflowFailException


class DataQualityOperator(BaseOperator):
    template_fields: Sequence[str] = ("run_date",)
    ui_color = "#e8f4ea"

    def __init__(
        self,
        *,
        tables: Sequence[str] | None = None,
        rules_path: str | None = None,
        run_date: str = "{{ ds }}",
        window_days: int | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.tables = list(tables) if tables else None
        self.rules_path = rules_path
        self.run_date = run_date
        self.window_days = window_days

    def execute(self, context: Any) -> dict[str, int]:
        from pathlib import Path

        from complaintradar.bq import make_client
        from complaintradar.config import get_settings
        from complaintradar.dq.rules import blocking_failures, load_rules
        from complaintradar.dq.runner import run_rules, write_results

        settings = get_settings()
        rules = load_rules(Path(self.rules_path) if self.rules_path else None)
        if self.tables:
            rules = [r for r in rules if r.table in self.tables]
        run_date = date.fromisoformat(self.run_date)
        window = self.window_days or settings.reload_window_days
        client = make_client(settings)

        results = run_rules(
            client, rules, settings, run_date=run_date, window_start=run_date - timedelta(days=window)
        )
        write_results(client, settings, context["run_id"], results)

        summary = {s: sum(r.status == s for r in results) for s in ("pass", "warn", "fail")}
        self.log.info("data quality summary: %s", summary)
        failed = blocking_failures(results)
        if failed:
            detail = "; ".join(f"{r.rule.id}: {r.message}" for r in failed)
            raise AirflowFailException(f"{len(failed)} blocking data-quality rule(s) failed: {detail}")
        return summary
