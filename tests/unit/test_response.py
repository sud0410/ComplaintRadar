from __future__ import annotations

import pandas as pd

from complaintradar.detection.response import ResponseParams, flag_response, score_response


def cohort(rows: list[tuple[str, int, int]], product: str = "Credit reporting") -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "cohort_week": "2026-11-09",
                "company": c,
                "product_group": product,
                "n_observable": n,
                "n_open_at_age": o,
            }
            for c, n, o in rows
        ]
    )


def test_slow_company_flagged_against_same_cohort_peers() -> None:
    df = cohort([("Slow", 1000, 630), ("Peer1", 1000, 20), ("Peer2", 900, 30)])
    alerts = flag_response(score_response(df))
    assert list(alerts["company"]) == ["Slow"]
    assert "63% of 1,000 complaints" in alerts.iloc[0]["reason"]


def test_everyone_slow_is_not_an_outlier() -> None:
    df = cohort([("A", 1000, 600), ("B", 1000, 620), ("C", 1000, 590)])
    assert flag_response(score_response(df)).empty


def test_small_cohort_skipped() -> None:
    df = cohort([("Tiny", 10, 10), ("Peer", 1000, 20)])
    assert flag_response(score_response(df)).empty


def test_leave_one_out_dominant_company_cannot_hide() -> None:
    # Dominant company is 90% of volume; pooled share would sit close to its own.
    df = cohort([("Big", 9000, 7000), ("P1", 500, 10), ("P2", 500, 15)])
    alerts = flag_response(score_response(df), ResponseParams())
    assert list(alerts["company"]) == ["Big"]
