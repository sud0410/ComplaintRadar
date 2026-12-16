"""Every SQL template renders with no leftover placeholders and parses as BigQuery SQL.

This cannot prove the SQL is correct against real tables (that needs BigQuery); it catches
typos, unbalanced parentheses and missing template variables without cloud credentials.
"""

from __future__ import annotations

import re

import pytest
import sqlglot

from complaintradar.config import Settings
from complaintradar.dq.rules import load_rules, render_sql
from complaintradar.sqlrender import list_sql, render

SETTINGS = Settings(gcp_project_id="demo-project")

# sqlglot does not parse BigQuery scripting (BEGIN ... EXCEPTION ... END). Strip only those
# control lines, then parse every statement inside the transaction. The test also asserts
# each transactional template keeps its rollback handler.
_SCRIPTING = re.compile(
    r"^\s*(BEGIN|BEGIN TRANSACTION;|COMMIT TRANSACTION;|EXCEPTION WHEN ERROR THEN|"
    r"ROLLBACK TRANSACTION;|RAISE USING MESSAGE = @@error\.message;|END;)\s*$",
    re.MULTILINE,
)


@pytest.mark.parametrize("name", list_sql())
def test_template_renders_and_parses(name: str) -> None:
    sql = render(name, SETTINGS, load_table="load_test")
    assert "${" not in sql
    if "BEGIN TRANSACTION" in sql:
        assert "ROLLBACK TRANSACTION" in sql and "COMMIT TRANSACTION" in sql
        sql = _SCRIPTING.sub("", sql)
    statements = [s for s in sqlglot.parse(sql, read="bigquery") if s is not None]
    assert statements, f"{name} parsed to nothing"


def test_every_dq_rule_parses() -> None:
    for rule in load_rules(None):
        sqlglot.parse_one(render_sql(rule, SETTINGS), read="bigquery")
