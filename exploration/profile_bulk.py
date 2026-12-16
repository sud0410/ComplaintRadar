"""Single-pass streaming profile of the CFPB bulk complaints file.

Reads complaints.csv straight out of the zip, row by row, so memory stays flat
regardless of file size. Writes a JSON report used for the Phase 1 schema and
cost decisions.

Usage:
    python -I exploration/profile_bulk.py data/bulk/complaints.csv.zip exploration/profile_report.json
"""

from __future__ import annotations

import csv
import io
import json
import re
import sys
import time
import zipfile
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

LOW_CARD = [
    "Product",
    "Sub-product",
    "Company public response",
    "Submitted via",
    "Company response to consumer",
    "Timely response?",
    "Tags",
    "State",
]
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
SUFFIX_RE = re.compile(
    r"\b(inc|incorporated|llc|l\.l\.c|corp|corporation|co|company|na|n\.a|ltd|plc|holdings?|group|the)\b"
)
NON_ALNUM_RE = re.compile(r"[^a-z0-9 ]+")


def company_key(name: str) -> str:
    """Crude normalisation used only to *detect* likely spelling variants."""
    s = name.lower().replace("&", " and ")
    s = NON_ALNUM_RE.sub(" ", s)
    s = SUFFIX_RE.sub(" ", s)
    return " ".join(s.split())


def parse_date(s: str) -> date | None:
    if not DATE_RE.match(s):
        return None
    try:
        return date.fromisoformat(s)
    except ValueError:
        return None


def main(zip_path: Path, out_path: Path) -> None:
    started = time.time()
    with zipfile.ZipFile(zip_path) as zf:
        member = zf.namelist()[0]
        raw = zf.open(member)
        text = io.TextIOWrapper(raw, encoding="utf-8", newline="")
        reader = csv.reader(text)
        header = next(reader)
        ncol = len(header)
        idx = {c: i for i, c in enumerate(header)}

        rows = 0
        bad_width = 0
        nulls = Counter()
        max_len = Counter()
        total_bytes = Counter()
        values: dict[str, Counter] = {c: Counter() for c in LOW_CARD}
        companies = Counter()
        issues = Counter()
        sub_issues = Counter()
        bad_dates = Counter()
        sample_bad_dates: dict[str, list[str]] = defaultdict(list)
        per_year = Counter()
        per_month = Counter()
        product_by_year: dict[int, Counter] = defaultdict(Counter)
        sent_before_received = 0
        sent_lag_days = Counter()  # bucketed
        in_progress_by_month = Counter()
        min_recv: date | None = None
        max_recv: date | None = None
        dup_ids = 0
        non_int_ids = 0
        seen = bytearray(8_000_000)  # bitset for ids up to 64M
        max_id = 0

        rc = idx["Date received"]
        sc = idx["Date sent to company"]
        pc = idx["Product"]
        cc = idx["Company"]
        ic = idx["Complaint ID"]
        rsp = idx["Company response to consumer"]

        for row in reader:
            rows += 1
            if len(row) != ncol:
                bad_width += 1
                continue
            for i, v in enumerate(row):
                col = header[i]
                if v == "":
                    nulls[col] += 1
                lv = len(v.encode("utf-8"))
                total_bytes[col] += lv
                if lv > max_len[col]:
                    max_len[col] = lv
            for c in LOW_CARD:
                values[c][row[idx[c]]] += 1
            companies[row[cc]] += 1
            issues[row[idx["Issue"]]] += 1
            sub_issues[row[idx["Sub-issue"]]] += 1

            # id uniqueness via bitset
            cid = row[ic]
            if cid.isdigit():
                n = int(cid)
                max_id = max(max_id, n)
                b, bit = divmod(n, 8)
                if b < len(seen):
                    if seen[b] & (1 << bit):
                        dup_ids += 1
                    else:
                        seen[b] |= 1 << bit
            else:
                non_int_ids += 1

            r = parse_date(row[rc])
            if r is None:
                bad_dates["Date received"] += 1
                if len(sample_bad_dates["Date received"]) < 5:
                    sample_bad_dates["Date received"].append(row[rc])
                continue
            s = parse_date(row[sc]) if row[sc] else None
            if row[sc] and s is None:
                bad_dates["Date sent to company"] += 1
                if len(sample_bad_dates["Date sent to company"]) < 5:
                    sample_bad_dates["Date sent to company"].append(row[sc])
            min_recv = r if min_recv is None or r < min_recv else min_recv
            max_recv = r if max_recv is None or r > max_recv else max_recv
            per_year[r.year] += 1
            per_month[f"{r.year}-{r.month:02d}"] += 1
            product_by_year[r.year][row[pc]] += 1
            if row[rsp] == "In progress":
                in_progress_by_month[f"{r.year}-{r.month:02d}"] += 1
            if s is not None:
                lag = (s - r).days
                if lag < 0:
                    sent_before_received += 1
                bucket = "neg" if lag < 0 else str(lag) if lag <= 3 else "4-14" if lag <= 14 else "15-60" if lag <= 60 else ">60"
                sent_lag_days[bucket] += 1

            if rows % 2_000_000 == 0:
                print(f"{rows:,} rows  {time.time() - started:.0f}s", file=sys.stderr, flush=True)

    # likely company-name variants: >1 raw name mapping to same crude key
    variant_groups: dict[str, list[tuple[str, int]]] = defaultdict(list)
    for name, n in companies.items():
        variant_groups[company_key(name)].append((name, n))
    variants = sorted(
        ([k, sorted(v, key=lambda t: -t[1])] for k, v in variant_groups.items() if len(v) > 1),
        key=lambda kv: -sum(n for _, n in kv[1]),
    )

    report = {
        "file": str(zip_path),
        "columns": header,
        "rows": rows,
        "bad_width_rows": bad_width,
        "seconds": round(time.time() - started, 1),
        "date_received_min": str(min_recv),
        "date_received_max": str(max_recv),
        "null_counts": dict(nulls),
        "max_bytes": dict(max_len),
        "avg_bytes": {c: round(total_bytes[c] / max(rows, 1), 2) for c in header},
        "total_csv_field_bytes": sum(total_bytes.values()),
        "complaint_id": {"duplicates": dup_ids, "non_integer": non_int_ids, "max": max_id},
        "bad_dates": dict(bad_dates),
        "sample_bad_dates": sample_bad_dates,
        "date_sent_before_received": sent_before_received,
        "sent_lag_days": dict(sent_lag_days),
        "per_year": dict(sorted(per_year.items())),
        "per_month": dict(sorted(per_month.items())),
        "in_progress_by_month": dict(sorted(in_progress_by_month.items())),
        "product_by_year": {y: dict(c.most_common()) for y, c in sorted(product_by_year.items())},
        "distinct": {c: len(v) for c, v in values.items()}
        | {"Company": len(companies), "Issue": len(issues), "Sub-issue": len(sub_issues)},
        "values": {c: dict(v.most_common(100)) for c, v in values.items()},
        "top_companies": companies.most_common(50),
        "companies_with_lt_10_rows": sum(1 for n in companies.values() if n < 10),
        "company_variant_groups_top": variants[:40],
        "company_variant_group_count": len(variants),
    }
    out_path.write_text(json.dumps(report, indent=1, default=str))
    print(f"done: {rows:,} rows in {report['seconds']}s -> {out_path}", file=sys.stderr)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
