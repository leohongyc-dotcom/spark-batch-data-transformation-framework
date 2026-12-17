"""Execution context passed to transformers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class TransformContext:
    job: str
    step_id: str
    run_id: str = ""
    spark: Any = None