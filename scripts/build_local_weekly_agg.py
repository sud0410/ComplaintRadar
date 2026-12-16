"""Stream the bulk zip into weekly counts by (week, raw company, raw product, sub-product).

This is the local equivalent of the raw->staging->agg path, used to produce the
detection and backtest results without BigQuery. Seeds are applied afterwards
(complaintradar.local_data), so editing a seed does not require a re-scan.

Weeks are ISO weeks (Monday start) on the UTC received date, the same as dim_date.

Usage:
    python -I scripts/build_local_weekly_agg.py data/bulk/complaints.csv.zip data/derived/weekly_raw_agg.parquet
"""

from __future__ import annotations

import sys
import time
import zipfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

COLS = {
    "Date received": "date_received",
    "Product": "product",
    "Sub-product": "sub_product",
    "Company": "company",
    "Date sent to company": "date_sent",
    "Company response to consumer": "company_response",
    "Timely response?": "timely",
}
KEYS = ["week_start", "company", "product", "sub_product"]


def aggregate_batch(df: pd.DataFrame) -> pd.DataFrame:
    recv = pd.to_datetime(df["date_received"].str.slice(0, 10), format="%Y-%m-%d")
    sent = pd.to_datetime(df["date_sent"].str.slice(0, 10), format="%Y-%m-%d", errors="coerce")
    resp = df["company_response"].fillna("")
    out = pd.DataFrame(
        {
            "week_start": (recv - pd.to_timedelta(recv.dt.weekday, unit="D")).dt.date,
            "company": df["company"].fillna(""),
            "product": df["product"].fillna(""),
            "sub_product": df["sub_product"].fillna(""),
            "n": 1,
            "n_untimely": (df["timely"] == "No").astype("int64"),
            "n_in_progress": (resp == "In progress").astype("int64"),
            "n_relief": resp.isin(
                ["Closed with monetary relief", "Closed with non-monetary relief", "Closed with relief"]
            ).astype("int64"),
            "n_date_anomaly": (sent < recv).astype("int64"),
        }
    )
    return out.groupby(KEYS, as_index=False, sort=False).sum()


def main(zip_path: Path, out_path: Path) -> None:
    t0 = time.time()
    parts: list[pd.DataFrame] = []
    rows = 0
    with zipfile.ZipFile(zip_path) as zf, zf.open(zf.namelist()[0]) as raw:
        reader = pacsv.open_csv(
            raw,
            read_options=pacsv.ReadOptions(block_size=64 << 20),
            convert_options=pacsv.ConvertOptions(
                include_columns=list(COLS),
                column_types={c: pa.string() for c in COLS},
                strings_can_be_null=True,
            ),
        )
        for batch in reader:
            df = batch.to_pandas().rename(columns=COLS)
            rows += len(df)
            parts.append(aggregate_batch(df))
            if len(parts) >= 20:  # keep memory flat: fold partial aggregates
                parts = [pd.concat(parts).groupby(KEYS, as_index=False, sort=False).sum()]
            print(f"{rows:,} rows {time.time() - t0:.0f}s", file=sys.stderr, flush=True)
    agg = pd.concat(parts).groupby(KEYS, as_index=False).sum()
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pandas(agg, preserve_index=False), out_path, compression="zstd")
    print(f"done: {rows:,} rows -> {len(agg):,} groups in {time.time() - t0:.0f}s", file=sys.stderr)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
