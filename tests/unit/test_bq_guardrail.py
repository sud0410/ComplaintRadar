from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from complaintradar.bq import CostCapError, build_job_config, resolve_cap, run_query
from complaintradar.config import GB, Settings

S = Settings(gcp_project_id="test-project", bq_max_bytes_billed=10 * GB, bq_hard_max_bytes_billed=50 * GB)


def test_default_cap_used_when_none_requested() -> None:
    assert resolve_cap(None, S) == 10 * GB


def test_smaller_cap_allowed() -> None:
    assert resolve_cap(1 * GB, S) == 1 * GB


@pytest.mark.parametrize("bad", [0, -1])
def test_non_positive_cap_rejected(bad: int) -> None:
    with pytest.raises(CostCapError):
        resolve_cap(bad, S)


def test_cap_above_hard_ceiling_rejected() -> None:
    with pytest.raises(CostCapError, match="hard ceiling"):
        resolve_cap(51 * GB, S)


def test_job_config_always_carries_cap_and_app_label() -> None:
    cfg = build_job_config(settings=S, labels={"task": "x"})
    assert cfg.maximum_bytes_billed == 10 * GB
    assert cfg.labels == {"app": "complaintradar", "task": "x"}


@dataclass
class FakeJob:
    job_id: str = "job_1"
    total_bytes_billed: int | None = 123
    total_bytes_processed: int | None = 456
    finished: bool = False

    def result(self) -> Any:
        self.finished = True
        return []


@dataclass
class FakeClient:
    calls: list[tuple[str, Any]] = field(default_factory=list)
    job: FakeJob = field(default_factory=FakeJob)

    def query(self, query: str, job_config: Any = None) -> FakeJob:
        self.calls.append((query, job_config))
        return self.job


def test_run_query_sends_cap_and_waits_for_result() -> None:
    client = FakeClient()
    job = run_query(client, "SELECT 1", max_bytes_billed=2 * GB, settings=S)
    sql, cfg = client.calls[0]
    assert sql == "SELECT 1"
    assert cfg.maximum_bytes_billed == 2 * GB
    assert job.finished


def test_run_query_refuses_before_calling_client() -> None:
    client = FakeClient()
    with pytest.raises(CostCapError):
        run_query(client, "SELECT 1", max_bytes_billed=100 * GB, settings=S)
    assert client.calls == []
