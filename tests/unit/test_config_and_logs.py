from __future__ import annotations

import json
import logging

import pytest
from pydantic import ValidationError

from complaintradar.config import Settings
from complaintradar.logs import JsonFormatter


def test_settings_read_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CR_GCP_PROJECT_ID", "my-proj")
    monkeypatch.setenv("CR_RELOAD_WINDOW_DAYS", "60")
    s = Settings()
    assert s.gcp_project_id == "my-proj"
    assert s.reload_window_days == 60
    assert s.dataset("marts") == "my-proj.cr_marts"


def test_defaults_match_phase1_decisions() -> None:
    s = Settings()
    assert s.reload_window_days == 90
    assert s.completeness_lag_days == 21


def test_unknown_layer_rejected() -> None:
    with pytest.raises(ValueError, match="unknown layer"):
        Settings(gcp_project_id="p").dataset("gold")


def test_bad_dataset_prefix_rejected() -> None:
    with pytest.raises(ValidationError):
        Settings(bq_dataset_prefix="cr-1; DROP")


def test_json_formatter_includes_extra_fields() -> None:
    rec = logging.LogRecord("t", logging.INFO, __file__, 1, "loaded %s", ("batch",), None)
    rec.rows = 42
    out = json.loads(JsonFormatter().format(rec))
    assert out["msg"] == "loaded batch"
    assert out["level"] == "info"
    assert out["rows"] == 42
    assert "ts" in out
