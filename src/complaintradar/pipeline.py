"""Pipeline steps called by the DAGs. DAG files stay thin; logic lives here.

Every step is idempotent for its inputs:
  * extracts overwrite files under data_dir/<batch_id>/
  * ingest is one BigQuery transaction keyed on row hash (re-running adds nothing)
  * marts are delete-and-reinsert from a date, inside a transaction
  * alerts MERGE on a deterministic alert_id
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from complaintradar.bq import make_client, run_query
from complaintradar.config import GB, Settings, get_settings
from complaintradar.ingest import (
    BatchCounts,
    ensure_schema,
    ingest_batch,
    load_parquet,
    load_seeds,
    record_run,
    safe_table_suffix,
)
from complaintradar.logs import get_logger
from complaintradar.seeds import seeds_dir
from complaintradar.sqlrender import render

log = get_logger(__name__)

FIRST_MONTH = date(2011, 12, 1)
MAX_QUARANTINE_SHARE = 0.01  # >1% malformed rows in an extract means the source changed: stop


class QuarantineThresholdError(RuntimeError):
    pass


def _bq() -> Any:
    from google.cloud import bigquery

    return bigquery


def setup(settings: Settings | None = None) -> None:
    s = settings or get_settings()
    client = make_client(s)
    ensure_schema(client, s)
    load_seeds(client, s, seeds_dir(s.seeds_dir))


# ---------- daily ----------


def batch_dir(settings: Settings, batch_id: str) -> Path:
    d = Path(settings.data_dir) / "batches" / batch_id
    d.mkdir(parents=True, exist_ok=True)
    return d


def extract_daily(run_date: date, batch_id: str, settings: Settings | None = None) -> dict[str, Any]:
    from complaintradar.sources.cfpb_api import extract_window, window

    s = settings or get_settings()
    start, end = window(run_date, s.reload_window_days)
    res = extract_window(s, start, end, batch_dir(s, batch_id))
    return {
        "start": start.isoformat(),
        "end": end.isoformat(),
        "rows": res.rows,
        "quarantined": res.quarantined,
    }


def validate_extract(extract: dict[str, Any]) -> dict[str, Any]:
    total = extract["rows"] + extract["quarantined"]
    share = extract["quarantined"] / total if total else 0.0
    if total == 0:
        raise QuarantineThresholdError("extract returned no rows; refusing to load an empty window")
    if share > MAX_QUARANTINE_SHARE:
        raise QuarantineThresholdError(f"{share:.2%} of rows quarantined (limit {MAX_QUARANTINE_SHARE:.0%})")
    return {**extract, "quarantine_share": share}


def write_quarantine_rows(client: Any, settings: Settings, batch_id: str, path: Path) -> int:
    """Replace this batch's quarantined rows. Delete + load job (not streaming inserts), so a
    retried task cannot duplicate rows and nothing sits in an undeletable streaming buffer."""
    bq = _bq()
    table = f"{settings.dataset('ops')}.quarantined_rows"
    run_query(
        client,
        f"DELETE FROM `{table}` WHERE batch_id = @b",
        max_bytes_billed=1 * GB,
        settings=settings,
        params=[bq.ScalarQueryParameter("b", "STRING", batch_id)],
    )
    if not path.exists() or path.stat().st_size == 0:
        return 0
    now = datetime.now(UTC).isoformat()
    payload = []
    for line in path.read_text().splitlines():
        if line.strip():
            r = json.loads(line)
            payload.append(
                {
                    "batch_id": batch_id,
                    "complaint_id": r.get("complaint_id"),
                    "raw_record": json.dumps(r["raw_record"]),
                    "reason": r["reason"],
                    "quarantined_at": now,
                }
            )
    cfg = bq.LoadJobConfig(
        write_disposition="WRITE_APPEND",
        schema=[
            bq.SchemaField("batch_id", "STRING"),
            bq.SchemaField("complaint_id", "STRING"),
            bq.SchemaField("raw_record", "JSON"),
            bq.SchemaField("reason", "STRING"),
            bq.SchemaField("quarantined_at", "TIMESTAMP"),
        ],
    )
    client.load_table_from_json(payload, table, job_config=cfg).result()
    return len(payload)


def load_and_ingest_daily(
    extract: dict[str, Any], batch_id: str, run_date: date, settings: Settings | None = None
) -> dict[str, int]:
    s = settings or get_settings()
    client = make_client(s)
    d = batch_dir(s, batch_id)
    table = load_parquet(client, s, [d / "records.parquet"], f"load_{safe_table_suffix(batch_id)}")
    start, end = date.fromisoformat(extract["start"]), date.fromisoformat(extract["end"])
    counts = ingest_batch(
        client,
        s,
        batch_id=batch_id,
        source="api",
        load_table=table,
        prune_start=start,
        prune_end=end,
        removal_window=(start, end),
    )
    n_q = write_quarantine_rows(client, s, batch_id, d / "quarantine.jsonl")
    client.delete_table(f"{s.dataset('raw')}.{table}", not_found_ok=True)
    return {**counts.__dict__, "rows_quarantined": n_q}


def refresh_marts(run_date: date, from_date: date, settings: Settings | None = None) -> None:
    s = settings or get_settings()
    bq = _bq()
    run_query(
        make_client(s),
        render("marts/refresh.sql", s),
        max_bytes_billed=s.bq_max_bytes_billed,
        labels={"step": "marts"},
        settings=s,
        params=[
            bq.ScalarQueryParameter("from_date", "DATE", from_date),
            bq.ScalarQueryParameter("run_date", "DATE", run_date),
            bq.ScalarQueryParameter("completeness_lag_days", "INT64", s.completeness_lag_days),
        ],
    )


def arrival_snapshot(run_date: date, settings: Settings | None = None) -> None:
    """Record today's per-day counts so the true publication lag can be measured going forward
    (it can't be reconstructed from the bulk file, which shows only the latest state)."""
    s = settings or get_settings()
    bq = _bq()
    run_query(
        make_client(s),
        render("ops/arrival_snapshot.sql", s),
        max_bytes_billed=2 * GB,
        labels={"step": "arrival"},
        settings=s,
        params=[bq.ScalarQueryParameter("run_date", "DATE", run_date)],
    )


def log_run(
    dag_id: str,
    run_id: str,
    run_date: date,
    batch_id: str,
    status: str,
    started_at: datetime,
    counts: dict[str, Any] | None = None,
    details: dict[str, Any] | None = None,
    settings: Settings | None = None,
) -> None:
    s = settings or get_settings()
    c = counts or {}
    record_run(
        make_client(s),
        s,
        run_id=run_id,
        dag_id=dag_id,
        task_id="record_run",
        logical_date=run_date,
        batch_id=batch_id,
        status=status,
        rows_in=c.get("rows_in"),
        rows_new=c.get("rows_new"),
        rows_changed=c.get("rows_changed"),
        rows_quarantined=c.get("rows_quarantined"),
        details=details or {},
        started_at=started_at,
        ended_at=datetime.now(UTC),
    )


# ---------- backfill ----------


def prepare_bulk(settings: Settings | None = None) -> list[str]:
    """Download (if changed) and split by month. Resumable: finished months are kept."""
    from complaintradar.sources.bulk import download, split_by_month

    s = settings or get_settings()
    root = Path(s.data_dir) / "bulk"
    zip_path = root / "complaints.csv.zip"
    download(s.cfpb_bulk_url, zip_path, timeout=s.http_timeout_seconds)
    counts = split_by_month(zip_path, root / "months")
    return sorted(counts)


def loaded_months(settings: Settings | None = None) -> set[str]:
    s = settings or get_settings()
    job = run_query(
        make_client(s),
        f"SELECT DISTINCT FORMAT_DATE('%Y-%m', month) AS m FROM `{s.dataset('ops')}.backfill_progress`",
        max_bytes_billed=100 * 1024**2,
        settings=s,
    )
    return {r["m"] for r in job.result()}


def months_to_load(all_months: list[str], done: set[str], max_months: int) -> list[str]:
    """Oldest first, skipping finished months. max_months > 0 caps the run (storage gate)."""
    todo = [m for m in sorted(all_months) if m not in done]
    return todo[:max_months] if max_months > 0 else todo


def backfill_month(month: str, settings: Settings | None = None) -> BatchCounts:
    from calendar import monthrange

    from complaintradar.sources.bulk import month_parts

    s = settings or get_settings()
    client = make_client(s)
    bq = _bq()
    y, m = map(int, month.split("-"))
    start, end = date(y, m, 1), date(y, m, monthrange(y, m)[1])
    batch_id = f"bulk_{month}"
    parts = month_parts(Path(s.data_dir) / "bulk" / "months", month)
    if not parts:
        raise FileNotFoundError(f"no parquet parts for {month}; run prepare_bulk first")
    table = load_parquet(client, s, parts, f"load_bulk_{month.replace('-', '_')}")
    counts = ingest_batch(
        client, s, batch_id=batch_id, source="bulk", load_table=table, prune_start=start, prune_end=end
    )
    run_query(
        client,
        f"""
      DELETE FROM `{s.dataset("ops")}.backfill_progress` WHERE month = @month;
      INSERT INTO `{s.dataset("ops")}.backfill_progress` VALUES
        (@month, @batch_id, @rows_in, @rows_new, @rows_changed, CURRENT_TIMESTAMP());""",
        max_bytes_billed=100 * 1024**2,
        settings=s,
        params=[
            bq.ScalarQueryParameter("month", "DATE", start),
            bq.ScalarQueryParameter("batch_id", "STRING", batch_id),
            bq.ScalarQueryParameter("rows_in", "INT64", counts.rows_in),
            bq.ScalarQueryParameter("rows_new", "INT64", counts.rows_new),
            bq.ScalarQueryParameter("rows_changed", "INT64", counts.rows_changed),
        ],
    )
    client.delete_table(f"{s.dataset('raw')}.{table}", not_found_ok=True)
    return counts


def storage_report(settings: Settings | None = None) -> list[dict[str, Any]]:
    """Physical vs logical bytes per table: the Phase 1 gate before loading everything."""
    s = settings or get_settings()
    job = run_query(
        make_client(s), render("ops/storage_report.sql", s), max_bytes_billed=100 * 1024**2, settings=s
    )
    rows = [dict(r) for r in job.result()]
    total_phys = sum(r.get("total_physical_bytes") or 0 for r in rows)
    log.info("storage report", extra={"tables": len(rows), "physical_gib": round(total_phys / GB, 3)})
    return rows


# ---------- weekly ----------


def weekly_alerts_and_summary(run_date: date, settings: Settings | None = None) -> dict[str, Any]:
    from complaintradar.alerts_job import run_weekly
    from complaintradar.detection.volume import last_complete_week
    from complaintradar.summary.weekly import weekly_summary

    s = settings or get_settings()
    client = make_client(s)
    alerts = run_weekly(client, s, run_date)
    week = last_complete_week(run_date, s.completeness_lag_days)
    text, method = weekly_summary(alerts.to_dict("records"), week.isoformat(), s)
    bq = _bq()
    run_query(
        client,
        f"""
      DELETE FROM `{s.dataset("marts")}.weekly_summary` WHERE week_start = @week;
      INSERT INTO `{s.dataset("marts")}.weekly_summary` VALUES (@week, @method, @summary, CURRENT_TIMESTAMP());""",
        max_bytes_billed=100 * 1024**2,
        settings=s,
        params=[
            bq.ScalarQueryParameter("week", "DATE", week),
            bq.ScalarQueryParameter("method", "STRING", method),
            bq.ScalarQueryParameter("summary", "STRING", text),
        ],
    )
    return {"week_start": week.isoformat(), "alerts": len(alerts), "summary_method": method}
