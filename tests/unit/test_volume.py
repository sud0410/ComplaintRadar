from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

from complaintradar.detection.volume import VolumeParams, flag_volume, last_complete_week, score_volume

WEEKS = pd.date_range("2024-01-01", periods=40, freq="7D")


def series(company: str, product: str, counts: list[int]) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "week_start": WEEKS[: len(counts)],
            "company": company,
            "product_group": product,
            "n_complaints": counts,
        }
    )


def run(agg: pd.DataFrame, **kw: object) -> pd.DataFrame:
    p = VolumeParams(**kw)  # type: ignore[arg-type]
    return flag_volume(score_volume(agg, p), p)


def test_spike_against_own_history_is_flagged_with_reason() -> None:
    agg = pd.concat([series("A", "Mortgage", [30] * 30 + [120]), series("B", "Mortgage", [200] * 31)])
    alerts = run(agg)
    assert list(alerts["company"]) == ["A"]
    row = alerts.iloc[0]
    assert row["observed"] == 120 and row["baseline_median"] == 30
    assert "120 complaints about A (Mortgage)" in row["reason"]
    assert "not proof of wrongdoing" in row["reason"]


def test_zero_mad_flat_series_uses_poisson_floor_not_infinite_z() -> None:
    agg = pd.concat([series("A", "Mortgage", [40] * 30 + [41]), series("B", "Mortgage", [200] * 31)])
    scored = score_volume(agg, VolumeParams())
    last = scored[(scored.company == "A")].iloc[-1]
    assert last["baseline_mad"] == 0
    assert last["robust_z"] == pytest.approx(1 / 40**0.5, rel=1e-6)
    assert run(agg).empty


def test_industry_wide_rise_does_not_flag_everyone() -> None:
    # every company doubles in the same week -> leave-one-out product trend explains it
    agg = pd.concat([series(c, "Debt collection", [50] * 30 + [100]) for c in "ABCDE"])
    assert run(agg).empty
    assert len(run(agg, product_adjust=False)) == 5


def test_short_history_not_scored() -> None:
    agg = pd.concat([series("A", "Mortgage", [0] * 0 + [30] * 8 + [300]), series("B", "Mortgage", [200] * 9)])
    assert run(agg).empty
    assert len(run(agg, min_history_weeks=8)) == 1


def test_minimum_volume() -> None:
    agg = pd.concat([series("A", "Mortgage", [2] * 30 + [15]), series("B", "Mortgage", [200] * 31)])
    assert run(agg).empty  # 15 < min_volume 20
    assert len(run(agg, min_volume=10)) == 1


def test_large_stable_series_needs_relative_jump() -> None:
    # +10% on a 50k series is a huge z but not a reportable ratio
    agg = pd.concat(
        [
            series("Bureau", "Credit reporting", [50_000] * 30 + [55_000]),
            series("Small", "Credit reporting", [100] * 31),
        ]
    )
    assert run(agg, product_adjust=False).empty


@pytest.mark.parametrize(
    ("as_of", "lag", "expected"),
    [
        (date(2026, 12, 15), 21, date(2026, 11, 16)),  # Tue: week 16-22 Nov ended 23 days ago
        (date(2026, 12, 13), 21, date(2026, 11, 16)),  # Sun: exactly 21 days
        (date(2026, 12, 12), 21, date(2026, 11, 9)),  # Sat: 16-22 Nov only 20 days ago
    ],
)
def test_last_complete_week(as_of: date, lag: int, expected: date) -> None:
    assert last_complete_week(as_of, lag) == expected
