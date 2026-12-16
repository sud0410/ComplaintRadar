"""Fetch official metadata (title, products, initial filing date) for selected CFPB actions.

Every URL is fetched live; a row is written only if the page returns HTTP 200.
Usage: python -I scripts/fetch_enforcement_metadata.py backtest/selection.csv data/enforcement_pages/metadata.csv
"""

from __future__ import annotations

import csv
import html
import re
import subprocess
import sys
import time
from datetime import date, datetime
from pathlib import Path

BASE = "https://www.consumerfinance.gov/enforcement/actions/"


def text(s: str) -> str:
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", s)).split())


def main(sel: Path, out: Path) -> None:
    rows = []
    for r in csv.DictReader(sel.open()):
        url = f"{BASE}{r['slug']}/"
        res = subprocess.run(
            ["curl", "-sS", "-w", "\n%{http_code}", "--max-time", "60", url],
            capture_output=True,
            text=True,
            check=True,
        )
        body, code = res.stdout.rsplit("\n", 1)
        title = text(re.search(r"<h1[^>]*>(.*?)</h1>", body, re.S).group(1)) if code == "200" else ""
        prod = re.search(r"Products?\s*</h3>(.*?)</(?:ul|div)>", body, re.S)
        products = (
            "; ".join(text(p) for p in re.findall(r"<li[^>]*>(.*?)</li>", prod.group(1), re.S))
            if prod
            else ""
        )
        filed = re.search(r"Initial filing date\s*(?:</[^>]+>\s*<[^>]+>\s*)*([A-Z]{3} \d{2}, \d{4})", body)
        filed_iso = datetime.strptime(filed.group(1).title(), "%b %d, %Y").date().isoformat() if filed else ""
        rows.append(
            {
                **r,
                "http_status": code,
                "title": title,
                "cfpb_products": products,
                "initial_filing_date": filed_iso,
                "url": url,
                "checked_on": date.today().isoformat(),
            }
        )
        print(code, filed_iso, products, "|", title[:60], file=sys.stderr)
        time.sleep(1)
    with out.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
