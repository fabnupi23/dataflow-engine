"""Writes a run's data quality report as JSON and as a self-contained HTML page."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from jinja2 import Environment, PackageLoader, select_autoescape

_env = Environment(
    loader=PackageLoader("dataflow.reporting", "templates"),
    autoescape=select_autoescape(["html"]),
    trim_blocks=True,
    lstrip_blocks=True,
)


def write_report(report: dict[str, Any], directory: Path) -> Path:
    """Writes ``report.json`` and ``report.html``; returns the HTML path."""
    directory.mkdir(parents=True, exist_ok=True)
    (directory / "report.json").write_text(
        json.dumps(report, indent=2, default=str), encoding="utf-8"
    )
    html = _env.get_template("report.html").render(report=report)
    path = directory / "report.html"
    path.write_text(html, encoding="utf-8")
    return path
