"""Error hierarchy for the framework."""

from __future__ import annotations

from typing import Any


class FrameworkError(Exception):
    """Base error for all framework failures."""


class ConfigError(FrameworkError):
    """Raised when a pipeline configuration is invalid."""


class ExecutionError(FrameworkError):
    """Raised when a pipeline step fails while executing."""


class DataQualityError(FrameworkError):
    """Raised when error-level data quality rules are violated."""

    def __init__(self, message: str, metrics: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.metrics = metrics or {}