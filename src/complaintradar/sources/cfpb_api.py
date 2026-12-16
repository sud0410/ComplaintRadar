"""Daily extract from the CFPB search API.

Phase 1 findings this module is built on:
  * format=csv works (format=json returns 404) and returns a whole day in one response;
  * date_received_min/max are both inclusive, so one day is min=D&max=D;
  * size=0 returns hits.total, used to reconcile every extracted day.
One request per day keeps responses small (~5 MB) and makes retries cheap.
"""

from __future__ import annotations

import io
import json
import time
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from complaintradar.config import Settings
from complaintradar.logs import get_logger
from complaintradar.parsing import Record, iter_records
from complaintradar.sources.files import write_parquet, write_quarantine

log = get_logger(__name__)


class ReconciliationError(RuntimeError):
    """Extracted rows for a day do not match the API's own total."""


@dataclass
class ExtractResult:
    days: int = 0
    rows: int = 0
    quarantined: int = 0
    per_day: dict[str, dict[str, int]] = field(default_factory=dict)


def session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=5, backoff_factor=2, status_forcelist=(429, 500, 502, 503, 504), allowed_methods=("GET",)
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.headers["User-Agent"] = "complaintradar/0.1"
    return s


def day_params(day: date, **extra: str) -> dict[str, str]:
    return {"date_received_min": day.isoformat(), "date_received_max": day.isoformat(), **extra}


def fetch_day_csv(s: requests.Session, settings: Settings, day: date) -> str:
    r = s.get(
        settings.cfpb_api_base,
        params=day_params(day, format="csv", no_aggs="true"),
        timeout=settings.http_timeout_seconds,
    )
    r.raise_for_status()
    return r.text


def fetch_day_total(s: requests.Session, settings: Settings, day: date) -> int:
    r = s.get(
        settings.cfpb_api_base,
        params=day_params(day, size="0", no_aggs="true"),
        timeout=settings.http_timeout_seconds,
    )
    r.raise_for_status()
    return int(r.json()["hits"]["total"]["value"])


def reconcile(extracted: int, api_total: int, tolerance: float = 0.005) -> bool:
    """True if extracted rows are within tolerance of the API total (records can be
    published between the two calls, so exact equality is too strict)."""
    if api_total == 0:
        return extracted == 0
    return abs(extracted - api_total) / api_total <= tolerance


def window(run_date: date, days: int) -> tuple[date, date]:
    return run_date - timedelta(days=days), run_date


def extract_window(settings: Settings, start: date, end: date, out_dir: Path) -> ExtractResult:
    """Extract [start, end] to out_dir/records.parquet + quarantine.jsonl + manifest.json.

    Idempotent: re-running overwrites the same files for the same window.
    """
    s = session()
    result = ExtractResult()
    good: list[Record] = []
    bad: list[tuple[Record, str]] = []
    day = start
    while day <= end:
        text = fetch_day_csv(s, settings, day)
        n_good = n_bad = 0
        for rec, reason in iter_records(io.StringIO(text)):
            if reason is None:
                good.append(rec)
                n_good += 1
            else:
                bad.append((rec, reason))
                n_bad += 1
        total = fetch_day_total(s, settings, day)
        if not reconcile(n_good + n_bad, total):
            raise ReconciliationError(f"{day}: extracted {n_good + n_bad} rows, API reports {total}")
        result.per_day[day.isoformat()] = {"rows": n_good, "quarantined": n_bad, "api_total": total}
        log.info("extracted day", extra={"day": day.isoformat(), "rows": n_good, "quarantined": n_bad})
        day += timedelta(days=1)
        time.sleep(0.3)  # be polite to a free public API
    result.days = len(result.per_day)
    result.rows = write_parquet(good, out_dir / "records.parquet")
    result.quarantined = write_quarantine(bad, out_dir / "quarantine.jsonl")
    (out_dir / "manifest.json").write_text(json.dumps(result.__dict__, indent=1))
    return result
