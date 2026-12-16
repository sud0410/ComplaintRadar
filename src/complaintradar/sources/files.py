"""Write canonical records to Parquet for BigQuery load jobs.

Load jobs are free (they don't use query quota). All columns are STRING so raw keeps
values exactly as published; typing happens in SQL.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from complaintradar.parsing import Record
from complaintradar.schema import CANONICAL_COLUMNS

RAW_SCHEMA = pa.schema([(c, pa.string()) for c in CANONICAL_COLUMNS])


def write_parquet(records: list[Record], path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pylist(records, schema=RAW_SCHEMA)
    pq.write_table(table, path, compression="zstd")
    return len(records)


def write_quarantine(rows: Iterable[tuple[Record, str]], path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    n = 0
    with path.open("w") as f:
        for rec, reason in rows:
            f.write(
                json.dumps({"complaint_id": rec.get("complaint_id"), "raw_record": rec, "reason": reason})
                + "\n"
            )
            n += 1
    return n
