from __future__ import annotations

from complaintradar.config import Settings
from complaintradar.summary.weekly import template_summary, unsupported_numbers, weekly_summary

ALERTS = [
    {
        "week_start": "2026-11-16",
        "company": "Unifin Inc.",
        "product_group": "Debt collection",
        "alert_type": "volume",
        "observed": 36,
        "expected": 9.877,
        "score": 4.16,
        "reason": "36 complaints about Unifin Inc. (Debt collection) in the week of 16 Nov 2026, 3.6x the expected 10.",
    },
    {
        "week_start": "2026-11-16",
        "company": "TClub Inc",
        "product_group": "Money transfer or virtual currency",
        "alert_type": "volume",
        "observed": 39,
        "expected": 6.461,
        "score": 5.66,
        "reason": "39 complaints about TClub Inc in the week of 16 Nov 2026, 6.0x the expected 6.",
    },
]
KEY = Settings(anthropic_api_key="test")  # never used for a real call: tests inject `llm`


def test_numbers_from_input_are_allowed() -> None:
    from complaintradar.summary.weekly import summary_rows

    rows = summary_rows(ALERTS)
    ok = "TClub Inc had 39 complaints, 6.0x the expected 6; Unifin Inc. had 36. 2 alerts in total."
    assert unsupported_numbers(ok, rows) == []
    assert unsupported_numbers("Complaints rose 250% to 1,234.", rows) == ["250", "1,234"]


def test_llm_output_with_invented_number_falls_back_to_template() -> None:
    text, method = weekly_summary(ALERTS, "2026-11-16", KEY, llm=lambda _: "Unifin had 99 complaints.")
    assert method == "template"
    assert text.startswith("Week of 2026-11-16: 2 alerts (2 volume, 0 response time).")


def test_valid_llm_output_is_used() -> None:
    good = "Two companies were flagged. TClub Inc received 39 complaints against an expected 6."
    text, method = weekly_summary(ALERTS, "2026-11-16", KEY, llm=lambda _: good)
    assert method == "llm" and text == good


def test_llm_failure_or_no_key_uses_template() -> None:
    def boom(_: str) -> str:
        raise RuntimeError("refused")

    assert weekly_summary(ALERTS, "2026-11-16", KEY, llm=boom)[1] == "template"
    assert weekly_summary(ALERTS, "2026-11-16", Settings())[1] == "template"


def test_llm_sees_only_computed_fields() -> None:
    seen: list[str] = []
    extra = [{**ALERTS[0], "raw_complaint_text": "SECRET"}]
    weekly_summary(extra, "2026-11-16", KEY, llm=lambda p: seen.append(p) or "ok")
    assert "SECRET" not in seen[0]


def test_empty_week_template() -> None:
    assert "no company+product pair" in template_summary([], "2026-11-16")
