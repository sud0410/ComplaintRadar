"""Backfill source: download the bulk zip and split it into per-month Parquet parts.

Why per month: staging and fact are partitioned by received month, so ingesting one
month per batch lets every MERGE prune to a single partition (a whole-file batch would
rewrite the full table each time). It is also the unit of resumability.

The 6 GB CSV is streamed row by row; memory stays bounded by `flush_rows`.
"""

from __future__ import annotations

import io
import json
import shutil
import zipfile
from collections import defaultdict
from pathlib import Path

import requests

from complaintradar.logs import get_logger
from complaintradar.parsing import Record, iter_records
from complaintradar.sources.files import write_parquet, write_quarantine

log = get_logger(__name__)


def download(url: str, dest: Path, timeout: int = 120) -> dict[str, str]:
    """Download if the remote file changed (by Last-Modified + size). Returns its metadata."""
    head = requests.head(url, timeout=timeout, allow_redirects=True)
    head.raise_for_status()
    meta = {
        "last_modified": head.headers.get("Last-Modified", ""),
        "size": head.headers.get("Content-Length", ""),
    }
    meta_path = dest.with_suffix(".meta.json")
    if dest.exists() and meta_path.exists() and json.loads(meta_path.read_text()) == meta:
        log.info("bulk file unchanged; skipping download", extra=meta)
        return meta
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(".part")
    with requests.get(url, stream=True, timeout=timeout) as r:
        r.raise_for_status()
        with tmp.open("wb") as f:
            shutil.copyfileobj(r.raw, f, length=1 << 20)
    tmp.replace(dest)  # atomic: a half-downloaded file is never mistaken for a complete one
    meta_path.write_text(json.dumps(meta))
    return meta


def month_key(rec: Record) -> str:
    return (rec["date_received"] or "")[:7]  # 'YYYY-MM'


def split_by_month(zip_path: Path, out_dir: Path, flush_rows: int = 200_000) -> dict[str, int]:
    """Write out_dir/month=YYYY-MM/part-NNNNN.parquet. Skips work if a complete manifest
    for this exact zip already exists (resumable)."""
    manifest = out_dir / "manifest.json"
    stamp = {"zip": zip_path.name, "size": zip_path.stat().st_size, "mtime": int(zip_path.stat().st_mtime)}
    if manifest.exists():
        done = json.loads(manifest.read_text())
        if done.get("stamp") == stamp and done.get("complete"):
            return dict(done["months"])
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)

    buffers: dict[str, list[Record]] = defaultdict(list)
    counts: dict[str, int] = defaultdict(int)
    parts: dict[str, int] = defaultdict(int)
    quarantined: list[tuple[Record, str]] = []
    buffered = 0

    def flush(month: str) -> None:
        nonlocal buffered
        rows = buffers.pop(month, [])
        if rows:
            write_parquet(rows, out_dir / f"month={month}" / f"part-{parts[month]:05d}.parquet")
            parts[month] += 1
            buffered -= len(rows)

    with zipfile.ZipFile(zip_path) as zf, zf.open(zf.namelist()[0]) as raw:
        text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
        for rec, reason in iter_records(text):
            if reason is not None:
                quarantined.append((rec, reason))
                continue
            m = month_key(rec)
            buffers[m].append(rec)
            counts[m] += 1
            buffered += 1
            if buffered >= flush_rows:
                flush(max(buffers, key=lambda k: len(buffers[k])))
    for m in list(buffers):
        flush(m)
    write_quarantine(quarantined, out_dir / "quarantine.jsonl")
    manifest.write_text(
        json.dumps(
            {"stamp": stamp, "complete": True, "months": counts, "quarantined": len(quarantined)}, indent=1
        )
    )
    return dict(counts)


def month_parts(out_dir: Path, month: str) -> list[Path]:
    return sorted((out_dir / f"month={month}").glob("part-*.parquet"))
