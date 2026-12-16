"""Runtime settings, read from environment variables (see .env.example).

Secrets never live here: Google credentials are found by the client library via
GOOGLE_APPLICATION_CREDENTIALS, which points at a key file outside the repo.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

GB = 1024**3


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CR_", env_file=None, extra="ignore", frozen=True)

    gcp_project_id: str = Field(default="", description="GCP project that owns the datasets and is billed")
    bq_location: str = "US"
    bq_dataset_prefix: str = "cr"

    # Guardrail: default cap for any query. Individual tasks may pass a smaller cap.
    bq_max_bytes_billed: int = Field(default=10 * GB, gt=0)
    # Absolute ceiling no caller may exceed, even when asking for a larger cap (e.g. backfill).
    bq_hard_max_bytes_billed: int = Field(default=50 * GB, gt=0)

    cfpb_api_base: str = "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"
    cfpb_bulk_url: str = "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"
    http_timeout_seconds: int = Field(default=120, gt=0)

    # Phase 1 evidence: statuses settle between day 60 and 90; counts complete at ~21 days.
    reload_window_days: int = Field(default=90, ge=1, le=400)
    completeness_lag_days: int = Field(default=21, ge=0, le=90)

    data_dir: str = "/opt/airflow/data"
    seeds_dir: str = ""  # empty = <repo>/seeds locally, /opt/complaintradar/seeds in the image

    # Weekly summary (LangChain). Empty key = template only, no LLM call.
    llm_model: str = "claude-opus-5-5"
    anthropic_api_key: str = Field(default="", repr=False)

    @field_validator("bq_dataset_prefix")
    @classmethod
    def _prefix_is_identifier(cls, v: str) -> str:
        if not v.replace("_", "").isalnum():
            raise ValueError("bq_dataset_prefix must be letters, digits and underscores")
        return v

    def dataset(self, layer: str) -> str:
        """Fully qualified dataset id for a layer: raw, staging, marts or ops."""
        if layer not in {"raw", "staging", "marts", "ops"}:
            raise ValueError(f"unknown layer: {layer}")
        return f"{self.gcp_project_id}.{self.bq_dataset_prefix}_{layer}"


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
