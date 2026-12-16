from __future__ import annotations

from datetime import date
from typing import Any

import pytest
from fastapi.testclient import TestClient

from complaintradar.api.app import app, get_repository


class FakeRepo:
    backend = "fake"

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def alerts(self, **kw: Any) -> list[dict[str, Any]]:
        self.calls.append(kw)
        return [
            {
                "week_start": date(2026, 11, 16),
                "company_id": 42,
                "company": "Unifin Inc.",
                "product_group": "Debt collection",
                "alert_type": "volume",
                "observed": 36,
                "expected": 9.9,
                "score": 4.2,
                "reason": "36 complaints ...",
                "model_version": "volume-v1",
            }
        ]

    def company_trend(self, company_id: int, weeks: int, product_group: str | None) -> dict[str, Any] | None:
        if company_id != 42:
            return None
        return {
            "company_id": 42,
            "company": "Unifin Inc.",
            "points": [
                {"week_start": date(2026, 11, 16), "product_group": "Debt collection", "n_complaints": 36}
            ],
        }

    def health(self) -> dict[str, Any]:
        return {"status": "ok", "backend": self.backend}


@pytest.fixture
def client_and_repo() -> Any:
    repo = FakeRepo()
    app.dependency_overrides[get_repository] = lambda: repo
    yield TestClient(app), repo
    app.dependency_overrides.clear()


def test_alerts_filters_pass_through_and_disclaimer(client_and_repo: Any) -> None:
    client, repo = client_and_repo
    r = client.get("/alerts", params={"company": "unifin", "alert_type": "volume", "limit": 5})
    assert r.status_code == 200
    body = r.json()
    assert body["count"] == 1 and "not proof of wrongdoing" in body["disclaimer"]
    assert repo.calls[0]["company"] == "unifin" and repo.calls[0]["limit"] == 5


@pytest.mark.parametrize(
    "params", [{"limit": 0}, {"limit": 501}, {"alert_type": "fraud"}, {"week_start": "x"}]
)
def test_alerts_rejects_bad_params(client_and_repo: Any, params: dict[str, Any]) -> None:
    client, _ = client_and_repo
    assert client.get("/alerts", params=params).status_code == 422


def test_trend_and_404(client_and_repo: Any) -> None:
    client, _ = client_and_repo
    assert client.get("/companies/42/trend").json()["points"][0]["n_complaints"] == 36
    assert client.get("/companies/7/trend").status_code == 404


def test_health(client_and_repo: Any) -> None:
    client, _ = client_and_repo
    assert client.get("/health").json()["status"] == "ok"


def test_api_is_read_only(client_and_repo: Any) -> None:
    client, _ = client_and_repo
    for path in ("/alerts", "/companies/42/trend", "/health"):
        assert client.post(path).status_code == 405
