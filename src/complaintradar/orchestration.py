"""Shared Airflow task defaults. Plain Python (no Airflow import) so unit tests can check them."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

# Every task gets retries and a timeout; DAG integrity tests enforce this.
DEFAULT_TASK_ARGS: dict[str, Any] = {
    "owner": "complaintradar",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=30),
}
