"""Reads and validates pipeline YAML files."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path

import yaml
from pydantic import ValidationError

from dataflow.core.errors import PipelineConfigError
from dataflow.pipeline.spec import PipelineSpec

MAX_PIPELINE_FILE_BYTES = 1_000_000


@dataclass(frozen=True, slots=True)
class LoadedPipeline:
    spec: PipelineSpec
    path: Path
    sha256: str

    @property
    def base_dir(self) -> Path:
        """Relative paths in the pipeline file are resolved against its folder."""
        return self.path.parent

    def resolve(self, path: Path) -> Path:
        return path if path.is_absolute() else (self.base_dir / path).resolve()


def _format_errors(exc: ValidationError) -> str:
    lines = []
    for error in exc.errors(include_input=False, include_url=False):
        location = ".".join(str(part) for part in error["loc"]) or "(root)"
        lines.append(f"  - {location}: {error['msg']}")
    return "\n".join(lines)


def parse_pipeline(text: str, source: str = "<string>") -> PipelineSpec:
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise PipelineConfigError(f"{source}: invalid YAML ({exc})") from exc
    if not isinstance(data, dict):
        raise PipelineConfigError(f"{source}: a pipeline must be a YAML mapping")
    try:
        return PipelineSpec.model_validate(data)
    except ValidationError as exc:
        raise PipelineConfigError(f"{source}: invalid pipeline\n{_format_errors(exc)}") from exc


def load_pipeline(path: Path) -> LoadedPipeline:
    path = path.resolve()
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise PipelineConfigError(f"Cannot read pipeline file {path}: {exc.strerror}") from exc
    if len(raw) > MAX_PIPELINE_FILE_BYTES:
        raise PipelineConfigError(f"{path.name}: pipeline file is larger than 1 MB")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PipelineConfigError(f"{path.name}: pipeline file must be UTF-8") from exc
    spec = parse_pipeline(text, path.name)
    return LoadedPipeline(spec=spec, path=path, sha256=hashlib.sha256(raw).hexdigest())
