from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from complaintradar.config import Settings
from complaintradar.dq.rules import Rule, RuleError, blocking_failures, evaluate, load_rules, render_sql
from complaintradar.dq.runner import result_rows, run_rules

S = Settings(gcp_project_id="proj")


def test_shipped_rules_load_and_cover_every_required_type() -> None:
    rules = load_rules()
    assert {r.type for r in rules} >= {
        "unique",
        "null_rate",
        "accepted_values",
        "freshness",
        "row_count_drift",
        "date_order",
    }
    assert {r.severity for r in rules} == {"error", "warn"}


@pytest.mark.parametrize("rule", load_rules(), ids=lambda r: r.id)
def test_every_shipped_rule_renders_one_number(rule: Rule) -> None:
    sql = render_sql(rule, S)
    assert "AS observed" in sql and "`proj.cr_" in sql


def test_render_unique_and_accepted_values() -> None:
    u = Rule(
        id="u", type="unique", table="staging.complaints", column="complaint_id", severity="error", max=0
    )
    assert render_sql(u, S) == (
        "SELECT COUNT(complaint_id) - COUNT(DISTINCT complaint_id) AS observed, COUNT(*) AS n "
        "FROM `proj.cr_staging.complaints`"
    )
    a = Rule(
        id="a",
        type="accepted_values",
        table="staging.complaints",
        column="x",
        values=("A",),
        severity="warn",
        max=0,
        where="date_received >= @window_start",
    )
    sql = render_sql(a, S)
    assert "NOT IN UNNEST(@accepted)" in sql and sql.endswith("WHERE date_received >= @window_start")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"type": "nope"},
        {"severity": "fatal"},
        {"table": "complaints"},
        {"column": "x; DROP TABLE y"},
        {"where": "1=1; DELETE"},
        {"type": "accepted_values"},  # no values
    ],
)
def test_invalid_rules_rejected(kwargs: dict[str, Any]) -> None:
    base: dict[str, Any] = {
        "id": "r",
        "type": "null_rate",
        "table": "staging.complaints",
        "column": "c",
        "severity": "error",
        "max": 0,
    }
    with pytest.raises(RuleError):
        Rule(**{**base, **kwargs})


def test_evaluate_threshold_and_severity() -> None:
    err = Rule(id="e", type="null_rate", table="staging.complaints", column="c", severity="error", max=0.1)
    warn = Rule(id="w", type="null_rate", table="staging.complaints", column="c", severity="warn", max=0.1)
    assert evaluate(err, 0.05, 100).status == "pass"
    assert evaluate(err, 0.2, 100).status == "fail"
    assert evaluate(warn, 0.2, 100).status == "warn"
    assert evaluate(err, None, 100).status == "fail"  # NULL observed is never a pass
    assert evaluate(err, 0, 0).status == "fail"  # empty scope fails unless allowed
    empty_ok = Rule(
        id="z", type="unique", table="marts.fact_alert", column="c", severity="error", max=0, allow_empty=True
    )
    assert evaluate(empty_ok, None, 0).status == "pass"
    results = [evaluate(err, 0.2, 10), evaluate(warn, 0.2, 10)]
    assert [r.rule.id for r in blocking_failures(results)] == ["e"]


@dataclass
class Job:
    row: dict[str, Any]
    job_id: str = "j"
    total_bytes_billed: int | None = 0
    total_bytes_processed: int | None = 0

    def result(self) -> list[dict[str, Any]]:
        return [self.row]


@dataclass
class Client:
    observed: dict[str, float | None]
    sql: list[str] = field(default_factory=list)

    def query(self, query: str, job_config: Any = None) -> Job:
        self.sql.append(query)
        assert job_config.maximum_bytes_billed > 0  # every DQ query is capped
        rule_id = next(k for k in self.observed if f"`proj.cr_staging.{k}`" in query)
        return Job({"observed": self.observed[rule_id], "n": 10})


def test_run_rules_with_fake_client() -> None:
    rules = [
        Rule(id="a", type="null_rate", table="staging.t1", column="c", severity="error", max=0),
        Rule(
            id="b",
            type="date_order",
            table="staging.t2",
            earlier="d1",
            later="d2",
            severity="warn",
            max=0.01,
            where="d1 >= @window_start",
        ),
    ]
    client = Client({"t1": 0.0, "t2": 0.5})
    res = run_rules(client, rules, S, run_date=date(2026, 12, 15), window_start=date(2026, 9, 16))
    assert [r.status for r in res] == ["pass", "warn"]
    rows = result_rows("run1", res)
    assert rows[1]["status"] == "warn" and rows[1]["threshold"] == 0.01


def test_rules_file_path_override(tmp_path: Path) -> None:
    p = tmp_path / "r.yml"
    p.write_text(
        "rules:\n  - {id: x, type: unique, table: marts.fact_alert, column: alert_id, severity: warn, max: 0}\n"
    )
    assert [r.id for r in load_rules(p)] == ["x"]
