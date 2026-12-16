"""DAG integrity: every DAG imports cleanly and every task has retries and a timeout.

Skipped when Airflow isn't installed (the fast CI job); runs inside the Docker image
in the `airflow-image` CI job.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("airflow")

from airflow.dag_processing.dagbag import DagBag

pytestmark = pytest.mark.airflow

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def dagbag() -> Any:
    return DagBag(dag_folder=str(DAGS_DIR))


def test_no_import_errors(dagbag: Any) -> None:
    assert dagbag.import_errors == {}


def test_at_least_one_dag(dagbag: Any) -> None:
    assert dagbag.dags


def test_every_task_has_retries_and_timeout(dagbag: Any) -> None:
    missing = [
        f"{dag_id}.{t.task_id}"
        for dag_id, dag in dagbag.dags.items()
        for t in dag.tasks
        if not t.retries or t.execution_timeout is None
    ]
    assert missing == []


def test_dags_do_not_catch_up_and_are_tagged(dagbag: Any) -> None:
    for dag_id, dag in dagbag.dags.items():
        assert dag.catchup is False, dag_id
        assert dag.tags, dag_id
