"""Render the version-controlled SQL templates in complaintradar/sql/.

Only identifiers (project and dataset names, temp table names) are substituted into
the text, and they are validated. All values go through BigQuery query parameters.
"""

from __future__ import annotations

import re
from importlib.resources import files
from string import Template

from complaintradar.config import Settings

_IDENT = re.compile(r"^[A-Za-z0-9_\-.]+$")


def template_vars(settings: Settings, **extra: str) -> dict[str, str]:
    p = settings.bq_dataset_prefix
    out = {
        "project": settings.gcp_project_id,
        "location": settings.bq_location,
        "location_lower": settings.bq_location.lower(),
        **{layer: settings.dataset(layer) for layer in ("raw", "staging", "marts", "ops")},
        **{f"{layer}_name": f"{p}_{layer}" for layer in ("raw", "staging", "marts", "ops")},
        **extra,
    }
    bad = {k: v for k, v in out.items() if v and not _IDENT.match(v)}
    if bad:
        raise ValueError(f"unsafe identifier(s) in SQL template vars: {bad}")
    return out


def load_sql(name: str) -> str:
    return files("complaintradar").joinpath("sql", name).read_text(encoding="utf-8")


def render(name: str, settings: Settings, **extra: str) -> str:
    return Template(load_sql(name)).substitute(template_vars(settings, **extra))


def list_sql() -> list[str]:
    root = files("complaintradar").joinpath("sql")
    return sorted(
        f"{d.name}/{f.name}"
        for d in root.iterdir()
        if d.is_dir()
        for f in d.iterdir()
        if f.name.endswith(".sql")
    )
