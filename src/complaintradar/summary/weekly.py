"""Weekly plain-English summary of computed alerts.

Guardrails:
  * The LLM sees ONLY the computed alert rows (no raw complaints, no other data).
  * Every number in its output must appear in that input (or be a simple count of
    it). If any number fails the check, or the call fails or is refused, we publish a
    deterministic template instead. The template is the floor, not an afterthought.
LangChain is used only here (project constraint), via langchain-anthropic.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from typing import Any

from complaintradar.config import Settings
from complaintradar.logs import get_logger

log = get_logger(__name__)

SUMMARY_FIELDS = (
    "week_start",
    "company",
    "product_group",
    "alert_type",
    "observed",
    "expected",
    "score",
    "reason",
)
_NUM = re.compile(r"(?<![A-Za-z])\d[\d,]*(?:\.\d+)?")

SYSTEM_PROMPT = (
    "You write a short weekly briefing for consumer groups, journalists and bank compliance teams about "
    "unusual patterns in US CFPB consumer complaints. Use only the alert rows provided. Do not add numbers, "
    "facts, causes or company context that are not in the rows. Say clearly that complaint counts are not "
    "adjusted for company size and that an alert is a prompt to investigate, not proof of wrongdoing. "
    "Plain English, at most 200 words, no headings."
)


def summary_rows(alerts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep only computed fields; round floats so the model sees the same figures it may quote."""
    rows = []
    for a in alerts:
        r = {k: a.get(k) for k in SUMMARY_FIELDS}
        for k in ("observed", "expected", "score"):
            v = r[k]
            if isinstance(v, float):
                r[k] = round(v, 2)
        r["week_start"] = str(r["week_start"])[:10]
        rows.append(r)
    return rows


def _norm(token: str) -> float:
    return float(token.replace(",", ""))


def allowed_numbers(rows: list[dict[str, Any]]) -> set[float]:
    """Every number that appears anywhere in the input payload, plus simple counts of it."""
    payload = json.dumps(rows, default=str)
    nums = {_norm(t) for t in _NUM.findall(payload)}
    nums |= {float(len(rows))}
    for t in ("volume", "response"):
        nums.add(float(sum(r["alert_type"] == t for r in rows)))
    nums.add(float(len({r["company"] for r in rows})))
    return nums


def unsupported_numbers(text: str, rows: list[dict[str, Any]]) -> list[str]:
    allowed = allowed_numbers(rows)
    return [t for t in _NUM.findall(text) if not any(abs(_norm(t) - a) < 1e-9 for a in allowed)]


def template_summary(rows: list[dict[str, Any]], week_start: str, top_n: int = 5) -> str:
    """Deterministic fallback. Volume and response-time alerts are listed separately because
    their scores are on different scales (robust z vs two-proportion z) and must not be ranked together."""
    if not rows:
        return (
            f"Week of {week_start}: no company+product pair met the alert thresholds. "
            "Complaint counts are not adjusted for company size."
        )
    vol = [r for r in rows if r["alert_type"] == "volume"]
    resp = [r for r in rows if r["alert_type"] == "response"]
    lines = [
        f"Week of {week_start}: {len(rows)} alerts ({len(vol)} volume, {len(resp)} response time).",
        "Complaint counts are not adjusted for company size; each alert is a prompt to investigate, "
        "not proof of wrongdoing.",
    ]
    for title, group in (("Unusual complaint volume", vol), ("Slow responses", resp)):
        if not group:
            continue
        top = sorted(group, key=lambda r: -(r["score"] or 0))[:top_n]
        more = f" (top {top_n} of {len(group)} by score)" if len(group) > top_n else ""
        lines += ["", f"{title}{more}:", *[f"- {r['reason']}" for r in top]]
    return "\n".join(lines)


def _llm_call(settings: Settings) -> Callable[[str], str]:
    from langchain_anthropic import ChatAnthropic
    from langchain_core.messages import HumanMessage, SystemMessage

    # Opus 5.5: thinking is always on and sampling params are rejected, so none are set.
    model = ChatAnthropic(
        model=settings.llm_model,
        api_key=settings.anthropic_api_key,
        max_tokens=4000,
        max_retries=2,
        timeout=120,
    )

    def call(user_text: str) -> str:
        msg = model.invoke([SystemMessage(SYSTEM_PROMPT), HumanMessage(user_text)])
        content = msg.content
        if isinstance(content, str):
            return content
        return "".join(b.get("text", "") for b in content if isinstance(b, dict) and b.get("type") == "text")

    return call


def weekly_summary(
    alerts: list[dict[str, Any]],
    week_start: str,
    settings: Settings,
    llm: Callable[[str], str] | None = None,
) -> tuple[str, str]:
    """Return (summary, method) where method is 'llm' or 'template'."""
    rows = summary_rows(alerts)
    fallback = template_summary(rows, week_start)
    if not rows or (llm is None and not settings.anthropic_api_key):
        return fallback, "template"
    try:
        call = llm or _llm_call(settings)
        text = call(f"Week of {week_start}. Alert rows (JSON):\n{json.dumps(rows, default=str)}").strip()
    except Exception as exc:  # any failure -> template, never a missing summary
        log.warning("llm summary failed; using template", extra={"error": str(exc)})
        return fallback, "template"
    bad = unsupported_numbers(text, rows)
    if not text or bad:
        log.warning("llm summary rejected; using template", extra={"unsupported_numbers": bad[:10]})
        return fallback, "template"
    return text, "llm"
