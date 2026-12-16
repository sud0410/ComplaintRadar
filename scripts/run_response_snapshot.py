"""One-cohort response-time snapshot from the bulk file (no history needed).

The bulk file is a single snapshot, so the only fair fixed-age comparison it supports
is *one* cohort against its peers: complaints received in the week starting
`cohort_week`, all observed at the same file date. With the file dated 2026-12-15 and
cohort 2026-11-09..15, every complaint is 30-36 days old. 94% of complaints are sent
to the company on the day received (Phase 1), so the received week stands in for the
sent week here; the pipeline uses the real sent date from status history.

Usage: python -I scripts/run_response_snapshot.py 2026-11-09
"""

from __future__ import annotations

import sys
from pathlib import Path

import pandas as pd

from complaintradar.detection.response import ResponseParams, flag_response, score_response

ROOT = Path(__file__).resolve().parents[1]


def main(cohort_week: str) -> None:
    agg = pd.read_parquet(ROOT / "results" / "data" / "agg_company_product_week.parquet")
    c = agg[agg["week_start"] == pd.Timestamp(cohort_week)].rename(
        columns={
            "week_start": "cohort_week",
            "n_complaints": "n_observable",
            "n_in_progress": "n_open_at_age",
        }
    )
    params = ResponseParams(age_days=30)
    alerts = flag_response(score_response(c, params), params)
    out = ROOT / "results" / "alerts" / f"response_snapshot_cohort_{cohort_week}.csv"
    cols = [
        "cohort_week",
        "company",
        "product_group",
        "n_observable",
        "n_open_at_age",
        "open_share",
        "peer_open_share",
        "z",
        "reason",
        "model_version",
    ]
    alerts[cols].to_csv(out, index=False, float_format="%.3f")
    print(f"{len(alerts)} response alerts -> {out}", file=sys.stderr)
    print(
        alerts[
            ["company", "product_group", "n_observable", "open_share", "peer_open_share", "z"]
        ].to_string(),
        file=sys.stderr,
    )


if __name__ == "__main__":
    main(sys.argv[1])
