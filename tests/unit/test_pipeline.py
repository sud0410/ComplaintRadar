from __future__ import annotations

import pytest

from complaintradar.pipeline import QuarantineThresholdError, months_to_load, validate_extract


def test_months_to_load_skips_done_and_caps() -> None:
    months = ["2012-01", "2011-12", "2012-02", "2012-03"]
    assert months_to_load(months, {"2011-12"}, 2) == ["2012-01", "2012-02"]
    assert months_to_load(months, {"2011-12"}, 0) == ["2012-01", "2012-02", "2012-03"]
    assert months_to_load(months, set(months), 0) == []


def test_validate_extract_thresholds() -> None:
    ok = validate_extract({"rows": 990, "quarantined": 10})
    assert ok["quarantine_share"] == pytest.approx(0.01)
    with pytest.raises(QuarantineThresholdError):
        validate_extract({"rows": 980, "quarantined": 20})
    with pytest.raises(QuarantineThresholdError):
        validate_extract({"rows": 0, "quarantined": 0})
