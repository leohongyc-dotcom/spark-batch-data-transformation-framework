"""Transformer plugin contract and registry.

Third-party plugins can register programmatically:

    registry.register("my_transform", MyTransformer)

or be discovered through the Python entry point group
``spark_transform_framework.transformers``.
"""

from __future__ import annotations

import importlib.metadata
from abc import ABC, abstractmethod
from typing import Any, ClassVar

from pydantic import BaseModel, ValidationError

from .context import TransformContext
from .errors import ConfigError
from .spec import StepSpec


class Transformer(ABC):
    """A reusable data transformation component."""

    name: ClassVar[str] = ""
    params_model: ClassVar[type[BaseModel]] = BaseModel

    def resolve_inputs(self, step: StepSpec, default_input: str | None) -> list[str]:
        """Return the names of sources/steps consumed by this step."""
        if step.inputs:
            return list(step.inputs)
        chosen = step.input or default_input
        if not chosen:
            raise ConfigError(f"step {step.id!r} has no input; set 'input' explicitly or place it after another step")
        return [chosen]

    @abstractmethod
    def transform(self, inputs: dict[str, Any], params: BaseModel, ctx: TransformContext) -> Any:
        """Apply the transformation and return a DataFrame-like object."""


class TransformerRegistry:
    def __init__(self) -> None:
        self._items: dict[str, type[Transformer]] = {}

    def register(self, name: str, transformer_cls: type[Transformer]) -> None:
        if not isinstance(transformer_cls, type) or not issubclass(transformer_cls, Transformer):
            raise TypeError("transformer_cls must be a subclass of Transformer")
        if not name or not name.replace("_", "").replace("-", "").isalnum():
            raise ValueError(f"invalid transformer name: {name!r}")
        self._items[name] = transformer_cls

    def get(self, name: str) -> type[Transformer]:
        try:
            return self._items[name]
        except KeyError as exc:
            known = ", ".join(sorted(self._items)) or "<none>"
            raise ConfigError(f"unknown transformer type {name!r}; registered: {known}") from exc

    def names(self) -> list[str]:
        return sorted(self._items)

    def validate_step(self, step: StepSpec) -> tuple[Transformer, BaseModel]:
        cls = self.get(step.type)
        try:
            params = cls.params_model.model_validate(step.params)
        except ValidationError as exc:
            details = "; ".join(
                f"{'.'.join(str(x) for x in err.get('loc', ())) or 'params'}: {err.get('msg')}"
                for err in exc.errors()
            )
            raise ConfigError(f"step {step.id!r} ({step.type}) parameter error: {details}") from exc
        return cls(), params

    def list_descriptors(self) -> list[dict[str, Any]]:
        result = []
        for name in self.names():
            cls = self._items[name]
            result.append(
                {
                    "name": name,
                    "class": cls.__name__,
                    "description": (cls.__doc__ or "").strip().splitlines()[0] if cls.__doc__ else "",
                    "params_schema": cls.params_model.model_json_schema(),
                }
            )
        return result

    def load_entry_points(self, group: str = "spark_transform_framework.transformers") -> None:
        try:
            entry_points = importlib.metadata.entry_points()
            if hasattr(entry_points, "select"):
                selected = entry_points.select(group=group)
            else:  # pragma: no cover - Python < 3.10 compatibility
                selected = entry_points.get(group, [])
            for ep in selected:
                self.register(ep.name, ep.load())
        except Exception:  # noqa: BLE001 - optional discovery should never break startup
            return


def default_registry() -> TransformerRegistry:
    """Create a registry populated with built-in transformers."""
    from .builtins import BUILTIN_TRANSFORMERS

    registry = TransformerRegistry()
    for name, cls in BUILTIN_TRANSFORMERS.items():
        registry.register(name, cls)
    return registry