"""Read-only API: /alerts, /companies/{id}/trend, /health. No writes, no logins.

Run locally (no cloud):   CR_API_BACKEND=local uvicorn complaintradar.api.app:app
Production (BigQuery):    CR_API_BACKEND=bigquery uvicorn complaintradar.api.app:app
"""

from __future__ import annotations

import os
from datetime import date
from functools import lru_cache
from pathlib import Path
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel

from complaintradar.api.repository import BigQueryRepository, LocalRepository, Repository
from complaintradar.config import get_settings

DISCLAIMER = (
    "Complaint counts are not adjusted for company size. An alert is a prompt to investigate, "
    "not proof of wrongdoing."
)


class Alert(BaseModel):
    week_start: date
    company_id: int
    company: str
    product_group: str
    alert_type: Literal["volume", "response"]
    observed: float | None
    expected: float | None
    score: float | None
    reason: str
    model_version: str


class AlertsResponse(BaseModel):
    disclaimer: str = DISCLAIMER
    count: int
    alerts: list[Alert]


class TrendPoint(BaseModel):
    week_start: date
    product_group: str
    n_complaints: int


class TrendResponse(BaseModel):
    disclaimer: str = DISCLAIMER
    company_id: int
    company: str
    points: list[TrendPoint]


@lru_cache(maxsize=1)
def get_repository() -> Repository:
    backend = os.environ.get("CR_API_BACKEND", "local")
    if backend == "bigquery":
        return BigQueryRepository(get_settings())
    results = Path(os.environ.get("CR_RESULTS_DIR", Path(__file__).resolve().parents[3] / "results"))
    return LocalRepository(results)


Repo = Annotated[Repository, Depends(get_repository)]
app = FastAPI(title="ComplaintRadar", version="0.1.0", description=DISCLAIMER)


@app.get("/health")
def health(repo: Repo) -> dict[str, Any]:
    return repo.health()


@app.get("/alerts", response_model=AlertsResponse)
def alerts(
    repo: Repo,
    week_start: date | None = None,
    company: Annotated[str | None, Query(max_length=100)] = None,
    product_group: Annotated[str | None, Query(max_length=100)] = None,
    alert_type: Literal["volume", "response"] | None = None,
    min_score: float | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 100,
) -> AlertsResponse:
    rows = repo.alerts(
        week_start=week_start,
        company=company,
        product_group=product_group,
        alert_type=alert_type,
        min_score=min_score,
        limit=limit,
    )
    return AlertsResponse(count=len(rows), alerts=[Alert(**r) for r in rows])


@app.get("/companies/{company_id}/trend", response_model=TrendResponse)
def company_trend(
    repo: Repo,
    company_id: int,
    weeks: Annotated[int, Query(ge=1, le=260)] = 52,
    product_group: Annotated[str | None, Query(max_length=100)] = None,
) -> TrendResponse:
    trend = repo.company_trend(company_id, weeks, product_group)
    if trend is None:
        raise HTTPException(status_code=404, detail="company not found")
    return TrendResponse(**trend)
