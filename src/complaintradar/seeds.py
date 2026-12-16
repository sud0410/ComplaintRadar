"""Version-controlled name mappings (seeds/*.csv).

product_map.csv: (product, sub_product) -> product_group. sub_product "*" is the
default for a product; an exact (product, sub_product) row overrides it. Keyed on
the pair because some old products combine two of today's (e.g. "Credit card or
prepaid card").

company_name_map.csv: raw company name -> canonical name. Identity by default; only
reviewed overrides are listed (auto-normalising would merge different companies).
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

UNMAPPED = "Unmapped"


def seeds_dir(configured: str = "") -> Path:
    if configured:
        return Path(configured)
    repo = Path(__file__).resolve().parents[2] / "seeds"
    return repo if repo.exists() else Path("/opt/complaintradar/seeds")


@dataclass(frozen=True)
class ProductMap:
    exact: dict[tuple[str, str], str]
    default: dict[str, str]

    def group(self, product: str | None, sub_product: str | None) -> str:
        p, sp = product or "", sub_product or ""
        return self.exact.get((p, sp)) or self.default.get(p) or UNMAPPED

    @property
    def groups(self) -> list[str]:
        return sorted(set(self.exact.values()) | set(self.default.values()))


def load_product_map(path: Path) -> ProductMap:
    exact: dict[tuple[str, str], str] = {}
    default: dict[str, str] = {}
    with path.open(newline="") as f:
        for row in csv.DictReader(f):
            p, sp, g = row["product"].strip(), row["sub_product"].strip(), row["product_group"].strip()
            target = default if sp == "*" else exact
            key: object = p if sp == "*" else (p, sp)
            if key in target:
                raise ValueError(f"duplicate product_map row: {p!r} / {sp!r}")
            target[key] = g  # type: ignore[index]
    return ProductMap(exact=exact, default=default)


def load_company_map(path: Path) -> dict[str, str]:
    with path.open(newline="") as f:
        mapping = {r["company_raw"]: r["company"] for r in csv.DictReader(f)}
    chained = [k for k, v in mapping.items() if v in mapping]
    if chained:
        raise ValueError(f"company_name_map targets must be canonical, not other raw names: {chained}")
    return mapping
