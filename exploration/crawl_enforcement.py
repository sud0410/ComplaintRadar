"""Crawl the CFPB enforcement-actions listing into a CSV of (date_filed, title, url, description).

This only lists what the CFPB itself publishes; selecting backtest rows from it is a
separate, manual step (see backtest/enforcement_actions.csv).

Usage: python -I exploration/crawl_enforcement.py data/enforcement_pages/all_actions.csv
"""

from __future__ import annotations

import csv
import html
import re
import sys
import subprocess
import time
from pathlib import Path

BASE = "https://www.consumerfinance.gov"
LIST_URL = BASE + "/enforcement/actions/?page={page}"
ARTICLE_RE = re.compile(r'<article class="o-post-preview".*?</article>', re.S)
DATE_RE = re.compile(r'<time datetime="(\d{4}-\d{2}-\d{2})')
LINK_RE = re.compile(r'<a href="(/enforcement/actions/[a-z0-9-]+/)">(.*?)</a>', re.S)
DESC_RE = re.compile(r'o-post-preview__description">\s*(.*?)\s*</div>', re.S)
TAG_RE = re.compile(r"<[^>]+>")


def clean(s: str) -> str:
    return " ".join(html.unescape(TAG_RE.sub("", s)).split())


def fetch(url: str) -> str:
    # The site rejects some non-browser user agents (403); plain curl is accepted.
    out = subprocess.run(
        ["curl", "-sSf", "--max-time", "60", url], capture_output=True, check=True, text=True
    )
    return out.stdout


def main(out: Path) -> None:
    rows: list[dict[str, str]] = []
    page = 1
    while True:
        try:
            articles = ARTICLE_RE.findall(fetch(LIST_URL.format(page=page)))
        except subprocess.CalledProcessError:
            if page == 1:
                raise
            break  # past the last page the site returns 404
        if not articles:
            break
        for a in articles:
            d, link, desc = DATE_RE.search(a), LINK_RE.search(a), DESC_RE.search(a)
            if not (d and link):
                continue
            rows.append(
                {
                    "date_filed": d.group(1),
                    "title": clean(link.group(2)),
                    "url": BASE + link.group(1),
                    "description": clean(desc.group(1)) if desc else "",
                }
            )
        print(f"page {page}: {len(articles)} items", file=sys.stderr)
        page += 1
        time.sleep(1.0)
    with out.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["date_filed", "title", "url", "description"])
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows)} actions -> {out}", file=sys.stderr)


if __name__ == "__main__":
    main(Path(sys.argv[1]))
