"""BigQuery access with a cost guardrail.

Every query in this project goes through run_query(), which always sets
maximum_bytes_billed. BigQuery then fails the job *before* billing if the scan
would exceed the cap, so a bad query cannot burn the 1 TiB free tier.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Protocol

from complaintradar.config import Settings, get_settings
from complaintradar.logs import get_logger

if TYPE_CHECKING:
    from google.cloud import bigquery

log = get_logger(__name__)


class CostCapError(ValueError):
    """Raised when a caller asks for no cap or a cap above the hard ceiling."""


class QueryJobLike(Protocol):
    total_bytes_billed: int | None
    total_bytes_processed: int | None
    job_id: str

    def result(self) -> Any: ...


class ClientLike(Protocol):
    # Loose on purpose: the real Client.query has many optional arguments; we only rely on these two.
    def query(self, query: str, *args: Any, **kwargs: Any) -> Any: ...


def resolve_cap(requested: int | None, settings: Settings) -> int:
    """Pick the byte cap for a query: requested, else default; never above the hard ceiling."""
    cap = settings.bq_max_bytes_billed if requested is None else requested
    if cap <= 0:
        raise CostCapError("maximum_bytes_billed must be a positive number of bytes")
    if cap > settings.bq_hard_max_bytes_billed:
        raise CostCapError(
            f"requested cap {cap:,} B exceeds hard ceiling {settings.bq_hard_max_bytes_billed:,} B"
        )
    return cap


def build_job_config(
    *,
    max_bytes_billed: int | None = None,
    params: Sequence[bigquery.ScalarQueryParameter] = (),
    labels: Mapping[str, str] | None = None,
    dry_run: bool = False,
    settings: Settings | None = None,
) -> bigquery.QueryJobConfig:
    from google.cloud import bigquery

    s = settings or get_settings()
    return bigquery.QueryJobConfig(
        maximum_bytes_billed=resolve_cap(max_bytes_billed, s),
        query_parameters=list(params),
        labels={"app": "complaintradar", **(labels or {})},
        dry_run=dry_run,
        use_query_cache=not dry_run,
    )


def run_query(
    client: ClientLike,
    sql: str,
    *,
    max_bytes_billed: int | None = None,
    params: Sequence[bigquery.ScalarQueryParameter] = (),
    labels: Mapping[str, str] | None = None,
    settings: Settings | None = None,
) -> QueryJobLike:
    """Run a query with a byte cap and log what it cost. Returns the finished job."""
    config = build_job_config(
        max_bytes_billed=max_bytes_billed, params=params, labels=labels, settings=settings
    )
    job: QueryJobLike = client.query(sql, job_config=config)
    job.result()
    log.info(
        "bq query done",
        extra={
            "job_id": job.job_id,
            "bytes_billed": job.total_bytes_billed,
            "bytes_processed": job.total_bytes_processed,
            "cap": config.maximum_bytes_billed,
            **{f"label_{k}": v for k, v in (labels or {}).items()},
        },
    )
    return job


def make_client(settings: Settings | None = None) -> bigquery.Client:
    """Real client. Credentials come from GOOGLE_APPLICATION_CREDENTIALS (never from code)."""
    from google.cloud import bigquery

    s = settings or get_settings()
    if not s.gcp_project_id:
        raise RuntimeError("CR_GCP_PROJECT_ID is not set; see .env.example")
    return bigquery.Client(project=s.gcp_project_id, location=s.bq_location)
