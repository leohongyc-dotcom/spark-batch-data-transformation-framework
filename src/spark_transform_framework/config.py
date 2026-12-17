"""Configuration loading with environment interpolation and path resolution."""

from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import yaml
from pydantic import ValidationError

from .errors import ConfigError
from .spec import PipelineSpec

_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")


class _YamlLoader(yaml.SafeLoader):
    """SafeLoader with YAML 1.1 booleans limited to true/false.

    PyYAML treats ``on`` / ``off`` / ``yes`` / ``no`` as booleans, which turns
    common config keys such as ``on: [id]`` (join keys) into True. We keep the
    standard YAML 1.2 behaviour so ``on`` stays a string.
    """


_YamlLoader.yaml_implicit_resolvers = {
    key: [(tag, regexp) for tag, regexp in values if tag != "tag:yaml.org,2002:bool"]
    for key, values in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
_YamlLoader.add_implicit_resolver(
    "tag:yaml.org,2002:bool",
    re.compile(r"^(?:true|True|TRUE|false|False|FALSE)$"),
    list("tTfF"),
)


def _expand_env(value: Any) -> Any:
    if isinstance(value, str):
        def _replace(match: re.Match[str]) -> str:
            name, default = match.group(1), match.group(2)
            if name in os.environ:
                return os.environ[name]
            if default is not None:
                return default
            raise ConfigError(f"environment variable {name!r} is not set (used in pipeline config)")

        return _ENV_RE.sub(_replace, value)
    if isinstance(value, list):
        return [_expand_env(item) for item in value]
    if isinstance(value, dict):
        return {key: _expand_env(item) for key, item in value.items()}
    return value


def _is_remote_path(path: str) -> bool:
    parsed = urlparse(path)
    return bool(parsed.scheme and len(parsed.scheme) > 1)


def _resolve_path(value: Any, base_dir: Path | None) -> Any:
    if not isinstance(value, str) or not value or _is_remote_path(value):
        return value
    if Path(value).is_absolute():
        return str(Path(value))
    if base_dir is None:
        return value
    return str((base_dir / value).resolve())


def _resolve_pipeline_paths(data: dict[str, Any], base_dir: Path | None) -> dict[str, Any]:
    if base_dir is None:
        return data

    def _resolve_source(source: Any) -> Any:
        if isinstance(source, dict) and isinstance(source.get("path"), str):
            source["path"] = _resolve_path(source["path"], base_dir)
        return source

    if isinstance(data.get("source"), dict):
        _resolve_source(data["source"])
    if isinstance(data.get("sources"), dict):
        for key, source in data["sources"].items():
            data["sources"][key] = _resolve_source(source)
    if isinstance(data.get("sink"), dict):
        data["sink"]["path"] = _resolve_path(data["sink"].get("path"), base_dir)
    if isinstance(data.get("quality"), dict):
        data["quality"]["quarantine_path"] = _resolve_path(
            data["quality"].get("quarantine_path"), base_dir
        )
    return data


def _format_validation_error(exc: ValidationError) -> str:
    lines = []
    for item in exc.errors():
        loc = ".".join(str(part) for part in item.get("loc", ())) or "<root>"
        lines.append(f"  - {loc}: {item.get('msg')}")
    return "invalid pipeline config:\n" + "\n".join(lines)


def parse_pipeline(data: dict[str, Any], *, base_dir: Path | None = None) -> PipelineSpec:
    """Validate a dict into a PipelineSpec and raise ConfigError on failure."""
    if not isinstance(data, dict):
        raise ConfigError("pipeline config root must be a mapping")
    expanded = _expand_env(data)
    resolved = _resolve_pipeline_paths(dict(expanded), base_dir)
    try:
        return PipelineSpec.model_validate(resolved)
    except ValidationError as exc:
        raise ConfigError(_format_validation_error(exc)) from exc


def load_pipeline(path: str | Path) -> PipelineSpec:
    """Load a YAML/JSON pipeline file. Relative paths resolve against the file's folder."""
    config_path = Path(path)
    if not config_path.exists():
        raise ConfigError(f"config file not found: {config_path}")
    text = config_path.read_text(encoding="utf-8")
    try:
        if config_path.suffix.lower() == ".json":
            data = json.loads(text)
        else:
            data = yaml.load(text, Loader=_YamlLoader)
    except Exception as exc:  # noqa: BLE001
        raise ConfigError(f"failed to parse config {config_path}: {exc}") from exc
    return parse_pipeline(data, base_dir=config_path.resolve().parent)