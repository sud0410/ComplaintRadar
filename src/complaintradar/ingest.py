"""BigQuery side of ingestion: load Parquet to a temp table, then run the atomic
ingest transaction (sql/ingest/ingest_batch.sql)."""

from __future__ import annotations

import csv
import json
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

from complaintradar.bq import run_query
from complaintradar.config import GB, Settings
from complaintradar.logs import get_logger
from complaintradar.sqlrender import render

log = get_logger(__name__)


@dataclass(frozen=True)
class BatchCounts:
    rows_in: int
    rows_new: int
    rows_changed: int


def _bq() -> Any:
    from google.cloud import bigquery

    return bigquery


def safe_table_suffix(batch_id: str) -> str:
    return "".join(ch if ch.isalnum() else "_" for ch in batch_id)


def ensure_schema(client: Any, settings: Settings) -> None:
    for name in ("ddl/00_datasets.sql", "ddl/10_tables.sql"):
        run_query(
            client, render(name, settings), max_bytes_billed=1 * GB, labels={"step": "ddl"}, settings=settings
        )


def load_parquet(client: Any, settings: Settings, paths: list[Path], table: str, dataset: str = "raw") -> str:
    """Load Parquet files into `<dataset>.<table>` (truncate, then append), expiring in 24h."""
    bigquery = _bq()
    table_id = f"{settings.dataset(dataset)}.{table}"
    for i, path in enumerate(paths):
        cfg = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition="WRITE_TRUNCATE" if i == 0 else "WRITE_APPEND",
        )
        with path.open("rb") as f:
            client.load_table_from_file(f, table_id, job_config=cfg).result()
    t = client.get_table(table_id)
    t.expires = datetime.now(UTC) + timedelta(days=1)
    client.update_table(t, ["expires"])
    return table


def load_seeds(client: Any, settings: Settings, seeds: Path) -> None:
    """Replace the seed tables with the version-controlled CSVs (free load jobs)."""
    bigquery = _bq()
    for name, table in (
        ("product_map.csv", "seed_product_map"),
        ("company_name_map.csv", "seed_company_name_map"),
    ):
        with (seeds / name).open(newline="") as f:
            rows = list(csv.DictReader(f))
        cfg = bigquery.LoadJobConfig(
            write_disposition="WRITE_TRUNCATE",
            autodetect=False,
            schema=[bigquery.SchemaField(k, "STRING") for k in rows[0]],
        )
        client.load_table_from_json(rows, f"{settings.dataset('staging')}.{table}", job_config=cfg).result()


def removal_guard(client: Any, settings: Settings, load_table: str, start: date, end: date) -> bool:
    """Allow removal detection only if every day in the window has >= 90% of the rows staging
    already holds for it. Protects against a partial extract marking live complaints removed."""
    bigquery = _bq()
    sql = f"""
      WITH b AS (SELECT SAFE.PARSE_DATE('%F', SUBSTR(date_received, 1, 10)) AS d, COUNT(*) AS n
                 FROM `{settings.dataset("raw")}.{load_table}` GROUP BY d),
           s AS (SELECT date_received AS d, COUNT(*) AS n FROM `{settings.dataset("staging")}.complaints`
                 WHERE date_received BETWEEN @start AND @end AND NOT is_removed GROUP BY d)
      SELECT COUNTIF(IFNULL(b.n, 0) < 0.9 * s.n) AS short_days FROM s LEFT JOIN b USING (d)"""
    job = run_query(
        client,
        sql,
        max_bytes_billed=2 * GB,
        settings=settings,
        params=[
            bigquery.ScalarQueryParameter("start", "DATE", start),
            bigquery.ScalarQueryParameter("end", "DATE", end),
        ],
    )
    short = next(iter(job.result()))["short_days"]
    if short:
        log.warning("removal detection skipped: extract looks incomplete", extra={"short_days": short})
    return bool(short == 0)


def ingest_batch(
    client: Any,
    settings: Settings,
    *,
    batch_id: str,
    source: str,
    load_table: str,
    prune_start: date,
    prune_end: date,
    removal_window: tuple[date, date] | None = None,
) -> BatchCounts:
    bigquery = _bq()
    detect = removal_window is not None and removal_guard(client, settings, load_table, *removal_window)
    w_start, w_end = removal_window or (prune_start, prune_end)
    params = [
        bigquery.ScalarQueryParameter("batch_id", "STRING", batch_id),
        bigquery.ScalarQueryParameter("source", "STRING", source),
        bigquery.ScalarQueryParameter("prune_start", "DATE", prune_start),
        bigquery.ScalarQueryParameter("prune_end", "DATE", prune_end),
        bigquery.ScalarQueryParameter("detect_removals", "BOOL", detect),
        bigquery.ScalarQueryParameter("window_start", "DATE", w_start),
        bigquery.ScalarQueryParameter("window_end", "DATE", w_end),
    ]
    sql = render("ingest/ingest_batch.sql", settings, load_table=load_table)
    job = run_query(
        client,
        sql,
        params=params,
        max_bytes_billed=settings.bq_max_bytes_billed,
        labels={"step": "ingest", "source": source},
        settings=settings,
    )
    row = next(iter(job.result()))
    counts = BatchCounts(int(row["rows_in"]), int(row["rows_new"]), int(row["rows_changed"]))
    log.info("ingested batch", extra={"batch_id": batch_id, **counts.__dict__, "removals_checked": detect})
    return counts


def record_run(client: Any, settings: Settings, **fields: Any) -> None:
    """Append one row to ops.pipeline_runs (parameterised; never string-formatted values)."""
    bigquery = _bq()
    cols = [
        "run_id",
        "dag_id",
        "task_id",
        "logical_date",
        "batch_id",
        "status",
        "rows_in",
        "rows_new",
        "rows_changed",
        "rows_quarantined",
        "bytes_billed",
        "details",
        "started_at",
        "ended_at",
    ]
    types = {
        "logical_date": "DATE",
        "started_at": "TIMESTAMP",
        "ended_at": "TIMESTAMP",
        **{c: "INT64" for c in cols if c.startswith(("rows_", "bytes_"))},
    }
    params = []
    for c in cols:
        v = fields.get(c)
        if c == "details":
            v = json.dumps(v or {}, default=str)
        params.append(bigquery.ScalarQueryParameter(c, types.get(c, "STRING"), v))
    sql = (
        f"INSERT INTO `{settings.dataset('ops')}.pipeline_runs` ({', '.join(cols)}) "
        f"VALUES ({', '.join('PARSE_JSON(@details)' if c == 'details' else '@' + c for c in cols)})"
    )
    run_query(client, sql, params=params, max_bytes_billed=100 * 1024**2, settings=settings)
