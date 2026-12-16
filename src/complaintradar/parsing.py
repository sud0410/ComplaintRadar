"""Parse CFPB complaint CSV (bulk file or API export) into canonical records.

Both sources share one header, but differ in two ways found in Phase 1:
  * the API writes nulls as the string "None"; the bulk file leaves them empty;
  * the API gives dates as UTC timestamps ("2026-11-02T00:33:03.000Z"); the bulk file
    gives the UTC date ("2026-11-02").
Raw keeps the source date string; `to_utc_date` is the single rule both Python and
SQL (SUBSTR(x, 1, 10)) use to derive the date, so both sources hash identically.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from datetime import date
from typing import IO

from complaintradar.schema import CANONICAL_COLUMNS, DATE_COLUMNS, NULL_TOKENS, SOURCE_COLUMNS

Record = dict[str, str | None]
_DATE_PREFIX = re.compile(r"^\d{4}-\d{2}-\d{2}(?:$|T)")


class SchemaError(ValueError):
    """The file header does not match the expected CFPB columns."""


@dataclass
class ParseResult:
    good: list[Record] = field(default_factory=list)
    quarantined: list[tuple[Record, str]] = field(default_factory=list)


def map_header(header: Iterable[str]) -> list[str]:
    """Validate a source header and return canonical names in file order."""
    cols = [h.strip().lstrip("﻿") for h in header]
    missing = set(SOURCE_COLUMNS) - set(cols)
    extra = set(cols) - set(SOURCE_COLUMNS)
    if missing or extra:
        raise SchemaError(f"header mismatch: missing={sorted(missing)} unexpected={sorted(extra)}")
    return [SOURCE_COLUMNS[c] for c in cols]


def clean_value(value: str | None) -> str | None:
    if value is None:
        return None
    v = value.strip()
    return None if v in NULL_TOKENS else v


def to_utc_date(value: str | None) -> date | None:
    """'2026-11-02' or '2026-11-02T00:33:03.000Z' -> date(2026, 11, 2). Raises on garbage."""
    if value is None:
        return None
    if not _DATE_PREFIX.match(value):
        raise ValueError(f"not an ISO date: {value!r}")
    return date.fromisoformat(value[:10])


def validate(rec: Record) -> str | None:
    """Return a quarantine reason, or None if the record is loadable."""
    cid = rec.get("complaint_id")
    if not cid or not cid.isdigit():
        return f"complaint_id not a positive integer: {cid!r}"
    if rec.get("date_received") is None:
        return "date_received is null"
    for col in DATE_COLUMNS:
        try:
            to_utc_date(rec.get(col))
        except ValueError as exc:
            return f"{col}: {exc}"
    if rec.get("company") is None:
        return "company is null"
    if rec.get("product") is None:
        return "product is null"
    return None


def iter_records(f: IO[str]) -> Iterator[tuple[Record, str | None]]:
    """Stream (record, quarantine_reason) pairs from an open CSV text stream."""
    reader = csv.reader(f)
    try:
        names = map_header(next(reader))
    except StopIteration as exc:
        raise SchemaError("empty file") from exc
    width = len(names)
    for line_no, row in enumerate(reader, start=2):
        if len(row) != width:
            bad: Record = {c: None for c in CANONICAL_COLUMNS}
            bad["complaint_id"] = row[-1] if row else None
            yield bad, f"line {line_no}: expected {width} fields, got {len(row)}"
            continue
        rec: Record = {name: clean_value(v) for name, v in zip(names, row, strict=True)}
        yield rec, validate(rec)


def parse_csv(f: IO[str]) -> ParseResult:
    out = ParseResult()
    for rec, reason in iter_records(f):
        if reason is None:
            out.good.append(rec)
        else:
            out.quarantined.append((rec, reason))
    return out
