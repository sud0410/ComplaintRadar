"""Turn the local weekly raw aggregate into agg_company_product_week rows.

Same output columns as the BigQuery mart, so detection and backtest code cannot
tell whether its input came from BigQuery or from the local bulk-file pass.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from complaintradar.seeds import load_company_map, load_product_map

AGG_COLUMNS = [
    "week_start",
    "company",
    "product_group",
    "n_complaints",
    "n_untimely",
    "n_in_progress",
    "n_relief",
]


def weekly_agg(raw: pd.DataFrame, seeds: Path) -> pd.DataFrame:
    pmap = load_product_map(seeds / "product_map.csv")
    cmap = load_company_map(seeds / "company_name_map.csv")
    pairs = raw[["product", "sub_product"]].drop_duplicates()
    pairs["product_group"] = [
        pmap.group(p, s) for p, s in zip(pairs["product"], pairs["sub_product"], strict=True)
    ]
    df = raw.merge(pairs, on=["product", "sub_product"], how="left")
    df["company"] = df["company"].map(lambda c: cmap.get(c, c))
    out = (
        df.groupby(["week_start", "company", "product_group"], as_index=False)[
            ["n", "n_untimely", "n_in_progress", "n_relief"]
        ]
        .sum()
        .rename(columns={"n": "n_complaints"})
    )
    out["week_start"] = pd.to_datetime(out["week_start"])
    return out[AGG_COLUMNS]
