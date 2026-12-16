"""Rough physical-vs-logical storage proxy: BigQuery logical bytes vs Parquet(zstd) on a sample.

Usage: python -I exploration/compression_probe.py data/bulk/complaints.csv.zip 2000000 /tmp/out.parquet
"""
from __future__ import annotations

import csv
import io
import itertools
import sys
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def bq_string_bytes(v: str) -> int:
    return 0 if v == "" else 2 + len(v.encode("utf-8"))  # NULL = 0, STRING = 2 + UTF-8 bytes


def main(zip_path: Path, n: int, out: Path) -> None:
    with zipfile.ZipFile(zip_path) as zf:
        f = io.TextIOWrapper(zf.open(zf.namelist()[0]), encoding="utf-8", newline="")
        r = csv.reader(f)
        header = next(r)
        rows = list(itertools.islice(r, n))
    cols = list(zip(*rows))
    logical_all_string = sum(bq_string_bytes(v) for c in cols for v in c)
    # typed: 2 DATE (8B) + INT64 id (8B) + remaining strings
    typed_idx = {header.index("Date received"), header.index("Date sent to company"), header.index("Complaint ID")}
    logical_typed = sum(
        (8 * len(c)) if i in typed_idx else sum(bq_string_bytes(v) for v in c) for i, c in enumerate(cols)
    )
    table = pa.table({h: pa.array([v or None for v in c]) for h, c in zip(header, cols)})
    pq.write_table(table, out, compression="zstd")
    size = out.stat().st_size
    print(f"rows={len(rows):,}")
    print(f"logical bytes/row all-STRING (raw-like) = {logical_all_string/len(rows):.1f}")
    print(f"logical bytes/row typed (staging-like)  = {logical_typed/len(rows):.1f}")
    print(f"parquet zstd bytes/row                  = {size/len(rows):.1f}")
    print(f"compression ratio vs typed logical      = {logical_typed/size:.1f}x")


if __name__ == "__main__":
    main(Path(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3]))
