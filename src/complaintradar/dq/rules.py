"""SQL data-quality rules defined in YAML, rendered to one-number queries.

Pure Python (no Airflow, no BigQuery client) so rendering and evaluation are unit
tested in CI; operators/dq.py is the thin Airflow wrapper.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from importlib.resources import files
from pathlib import Path
from typing import Any

import yaml

from complaintradar.config import Settings

RULE_TYPES = ("unique", "null_rate", "accepted_values", "freshness", "row_count_drift", "date_order")
SEVERITIES = ("error", "warn")
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLE = re.compile(r"^(raw|staging|marts|ops)\.[A-Za-z_][A-Za-z0-9_]*$")
# `where` is repo-controlled, but still restricted to a conservative character set.
_WHERE = re.compile(r"^[A-Za-z0-9_ @<>=!.,()'-]*$")


class RuleError(ValueError):
    pass


@dataclass(frozen=True)
class Rule:
    id: str
    type: str
    table: str
    severity: str
    max: float
    column: str | None = None
    where: str | None = None
    values: tuple[str, ...] = ()
    earlier: str | None = None
    later: str | None = None
    lag_days: int = 21
    allow_empty: bool = False

    def __post_init__(self) -> None:
        if self.type not in RULE_TYPES:
            raise RuleError(f"{self.id}: unknown type {self.type!r}")
        if self.severity not in SEVERITIES:
            raise RuleError(f"{self.id}: severity must be error|warn")
        if not _TABLE.match(self.table):
            raise RuleError(f"{self.id}: table must be <layer>.<table>, got {self.table!r}")
        for name in ("column", "earlier", "later"):
            v = getattr(self, name)
            if v is not None and not _IDENT.match(v):
                raise RuleError(f"{self.id}: bad identifier {v!r}")
        if self.where is not None and not _WHERE.match(self.where):
            raise RuleError(f"{self.id}: `where` contains disallowed characters")
        needs_col = self.type in ("unique", "null_rate", "accepted_values", "freshness", "row_count_drift")
        if needs_col and not self.column:
            raise RuleError(f"{self.id}: {self.type} needs `column`")
        if self.type == "accepted_values" and not self.values:
            raise RuleError(f"{self.id}: accepted_values needs `values`")
        if self.type == "date_order" and not (self.earlier and self.later):
            raise RuleError(f"{self.id}: date_order needs `earlier` and `later`")


@dataclass(frozen=True)
class DQResult:
    rule: Rule
    observed: float | None
    passed: bool
    message: str = field(default="")

    @property
    def status(self) -> str:
        return "pass" if self.passed else ("fail" if self.rule.severity == "error" else "warn")


def load_rules(path: Path | None = None) -> list[Rule]:
    text = path.read_text() if path else files("complaintradar").joinpath("dq", "rules.yml").read_text()
    raw: dict[str, Any] = yaml.safe_load(text)
    rules = []
    for r in raw["rules"]:
        r = dict(r)
        r["values"] = tuple(r.get("values", ()))
        rules.append(Rule(**r))
    ids = [r.id for r in rules]
    if len(ids) != len(set(ids)):
        raise RuleError("duplicate rule ids")
    return rules


def render_sql(rule: Rule, settings: Settings) -> str:
    layer, name = rule.table.split(".")
    table = f"`{settings.dataset(layer)}.{name}`"
    where = f" WHERE {rule.where}" if rule.where else ""
    c = rule.column
    if rule.type == "unique":
        return f"SELECT COUNT({c}) - COUNT(DISTINCT {c}) AS observed, COUNT(*) AS n FROM {table}{where}"
    if rule.type == "null_rate":
        return f"SELECT SAFE_DIVIDE(COUNTIF({c} IS NULL), COUNT(*)) AS observed, COUNT(*) AS n FROM {table}{where}"
    if rule.type == "accepted_values":
        return (
            f"SELECT COUNTIF({c} IS NOT NULL AND {c} NOT IN UNNEST(@accepted)) AS observed, COUNT(*) AS n "
            f"FROM {table}{where}"
        )
    if rule.type == "freshness":
        return (
            f"SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX({c}), HOUR) AS observed, COUNT(*) AS n "
            f"FROM {table}{where}"
        )
    if rule.type == "date_order":
        return (
            f"SELECT SAFE_DIVIDE(COUNTIF({rule.later} < {rule.earlier}), COUNT(*)) AS observed, COUNT(*) AS n "
            f"FROM {table}{where}"
        )
    # row_count_drift: last complete week vs mean of the 4 weeks before it
    lag = int(rule.lag_days)
    return (
        f"WITH d AS (SELECT {c} AS d FROM {table} WHERE {c} BETWEEN DATE_SUB(@run_date, INTERVAL {lag + 35} DAY) "
        f"AND DATE_SUB(@run_date, INTERVAL {lag + 1} DAY)), "
        f"w AS (SELECT COUNTIF(d > DATE_SUB(@run_date, INTERVAL {lag + 8} DAY)) AS cur, "
        f"COUNTIF(d <= DATE_SUB(@run_date, INTERVAL {lag + 8} DAY)) / 4 AS base, COUNT(*) AS n FROM d) "
        f"SELECT SAFE_DIVIDE(ABS(cur - base), base) AS observed, n FROM w"
    )


def evaluate(rule: Rule, observed: float | None, n_rows: int) -> DQResult:
    if n_rows == 0:
        ok = rule.allow_empty
        return DQResult(rule, None, ok, "table/scope is empty" + ("" if ok else " (not allowed)"))
    if observed is None:
        return DQResult(rule, None, False, "rule returned NULL")
    ok = float(observed) <= rule.max
    return DQResult(rule, float(observed), ok, f"observed {observed} {'<=' if ok else '>'} max {rule.max}")


def blocking_failures(results: list[DQResult]) -> list[DQResult]:
    return [r for r in results if r.status == "fail"]
