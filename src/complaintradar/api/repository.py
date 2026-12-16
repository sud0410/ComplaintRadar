"""Data access for the read-only API.

Two backends behind one Protocol:
  * BigQueryRepository - production; parameterised queries, each with a byte cap.
  * LocalRepository    - reads results/ produced by scripts/run_backtest.py, so the API
    can be demoed and tested with no cloud account.
"""

from __future__ import annotations

import hashlib
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Protocol

import pandas as pd

from complaintradar.config import GB, Settings


class Repository(Protocol):
    backend: str

    def alerts(
        self,
        *,
        week_start: date | None,
        company: str | None,
        product_group: str | None,
        alert_type: str | None,
        min_score: float | None,
        limit: int,
    ) -> list[dict[str, Any]]: ...

    def company_trend(
        self, company_id: int, weeks: int, product_group: str | None
    ) -> dict[str, Any] | None: ...

    def health(self) -> dict[str, Any]: ...


def local_company_id(name: str) -> int:
    """Stable signed 64-bit id for the local backend (BigQuery uses FARM_FINGERPRINT)."""
    return int.from_bytes(hashlib.sha256(name.encode()).digest()[:8], "big", signed=True)


class LocalRepository:
    backend = "local"

    def __init__(self, results_dir: Path) -> None:
        self.agg = pd.read_parquet(results_dir / "data" / "agg_company_product_week.parquet")
        alerts = [pd.read_csv(p) for p in sorted((results_dir / "alerts").glob("*.csv"))]
        frames = []
        for a in alerts:
            if "cohort_week" in a.columns:
                a = a.rename(
                    columns={
                        "cohort_week": "week_start",
                        "open_share": "observed",
                        "peer_open_share": "expected",
                        "z": "score",
                    }
                )
                a["alert_type"] = "response"
            else:
                a["alert_type"] = "volume"
            frames.append(a)
        self.alert_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        if not self.alert_df.empty:
            self.alert_df["company_id"] = self.alert_df["company"].map(local_company_id)
        self.names = {local_company_id(c): c for c in self.agg["company"].unique()}
        self.mtime = datetime.fromtimestamp(
            (results_dir / "data" / "agg_company_product_week.parquet").stat().st_mtime, tz=UTC
        )

    def alerts(
        self,
        *,
        week_start: date | None,
        company: str | None,
        product_group: str | None,
        alert_type: str | None,
        min_score: float | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        df = self.alert_df
        if df.empty:
            return []
        if week_start:
            df = df[pd.to_datetime(df["week_start"]).dt.date == week_start]
        if company:
            df = df[df["company"].str.contains(company, case=False, regex=False)]
        if product_group:
            df = df[df["product_group"] == product_group]
        if alert_type:
            df = df[df["alert_type"] == alert_type]
        if min_score is not None:
            df = df[df["score"] >= min_score]
        df = df.sort_values(["week_start", "score"], ascending=[False, False]).head(limit)
        cols = [
            "week_start",
            "company_id",
            "company",
            "product_group",
            "alert_type",
            "observed",
            "expected",
            "score",
            "reason",
            "model_version",
        ]
        return [{k: (None if pd.isna(v) else v) for k, v in r.items()} for r in df[cols].to_dict("records")]

    def company_trend(self, company_id: int, weeks: int, product_group: str | None) -> dict[str, Any] | None:
        name = self.names.get(company_id)
        if name is None:
            return None
        df = self.agg[self.agg["company"] == name]
        if product_group:
            df = df[df["product_group"] == product_group]
        last = df["week_start"].max()
        df = df[df["week_start"] > last - pd.Timedelta(weeks=weeks)]
        points = (
            df.groupby(["week_start", "product_group"], as_index=False)["n_complaints"]
            .sum()
            .sort_values("week_start")
        )
        return {
            "company_id": company_id,
            "company": name,
            "points": [
                {
                    "week_start": r.week_start.date(),
                    "product_group": r.product_group,
                    "n_complaints": int(r.n_complaints),
                }
                for r in points.itertuples()
            ],
        }

    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "backend": self.backend,
            "data_as_of": self.mtime.isoformat(),
            "alerts_loaded": len(self.alert_df),
        }


class BigQueryRepository:
    backend = "bigquery"

    def __init__(self, settings: Settings, client: Any | None = None) -> None:
        from complaintradar.bq import make_client

        self.s = settings
        self.client = client or make_client(settings)
        self.m = settings.dataset("marts")

    def _rows(self, sql: str, params: list[Any]) -> list[dict[str, Any]]:
        from complaintradar.bq import run_query

        job = run_query(
            self.client, sql, params=params, max_bytes_billed=1 * GB, labels={"step": "api"}, settings=self.s
        )
        return [dict(r) for r in job.result()]

    def alerts(
        self,
        *,
        week_start: date | None,
        company: str | None,
        product_group: str | None,
        alert_type: str | None,
        min_score: float | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        from google.cloud import bigquery as bq

        sql = f"""
          SELECT week_start, company_id, company, product_group, alert_type, observed, expected, score,
                 reason, model_version
          FROM `{self.m}.fact_alert`
          WHERE (@week IS NULL OR week_start = @week)
            AND (@company IS NULL OR CONTAINS_SUBSTR(company, @company))
            AND (@product IS NULL OR product_group = @product)
            AND (@type IS NULL OR alert_type = @type)
            AND (@min_score IS NULL OR score >= @min_score)
          ORDER BY week_start DESC, score DESC
          LIMIT @limit"""
        return self._rows(
            sql,
            [
                bq.ScalarQueryParameter("week", "DATE", week_start),
                bq.ScalarQueryParameter("company", "STRING", company),
                bq.ScalarQueryParameter("product", "STRING", product_group),
                bq.ScalarQueryParameter("type", "STRING", alert_type),
                bq.ScalarQueryParameter("min_score", "FLOAT64", min_score),
                bq.ScalarQueryParameter("limit", "INT64", limit),
            ],
        )

    def company_trend(self, company_id: int, weeks: int, product_group: str | None) -> dict[str, Any] | None:
        from google.cloud import bigquery as bq

        names = self._rows(
            f"SELECT company FROM `{self.m}.dim_company` WHERE company_id = @id",
            [bq.ScalarQueryParameter("id", "INT64", company_id)],
        )
        if not names:
            return None
        points = self._rows(
            f"""
          SELECT a.week_start, p.product_group, a.n_complaints
          FROM `{self.m}.agg_company_product_week` a JOIN `{self.m}.dim_product` p USING (product_id)
          WHERE a.company_id = @id AND a.week_start >= DATE_SUB(CURRENT_DATE(), INTERVAL @weeks WEEK)
            AND (@product IS NULL OR p.product_group = @product)
          ORDER BY a.week_start""",
            [
                bq.ScalarQueryParameter("id", "INT64", company_id),
                bq.ScalarQueryParameter("weeks", "INT64", weeks),
                bq.ScalarQueryParameter("product", "STRING", product_group),
            ],
        )
        return {"company_id": company_id, "company": names[0]["company"], "points": points}

    def health(self) -> dict[str, Any]:
        rows = self._rows(
            f"""
          SELECT MAX(ended_at) AS last_success FROM `{self.s.dataset("ops")}.pipeline_runs`
          WHERE status = 'success' AND dag_id = 'daily_complaints'
            AND started_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 14 DAY)""",
            [],
        )
        last = rows[0]["last_success"] if rows else None
        age_h = (datetime.now(UTC) - last).total_seconds() / 3600 if last else None
        status = "ok" if age_h is not None and age_h <= 48 else "degraded"
        return {
            "status": status,
            "backend": self.backend,
            "last_successful_daily_run": last.isoformat() if last else None,
            "hours_since_last_success": round(age_h, 1) if age_h is not None else None,
        }
