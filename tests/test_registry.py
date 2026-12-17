from __future__ import annotations

from typing import Any

import pytest
from pydantic import BaseModel, Field

from spark_transform_framework.context import TransformContext
from spark_transform_framework.errors import ConfigError
from spark_transform_framework.registry import Transformer, TransformerRegistry
from spark_transform_framework.spec import StepSpec


class AddPrefixParams(BaseModel):
    prefix: str = Field(min_length=1)


class AddPrefixTransformer(Transformer):
    name = "add_prefix"
    params_model = AddPrefixParams

    def transform(self, inputs: dict[str, Any], params: AddPrefixParams, ctx: TransformContext) -> Any:
        return inputs


def test_register_and_validate_custom_plugin() -> None:
    registry = TransformerRegistry()
    registry.register("add_prefix", AddPrefixTransformer)
    step = StepSpec(id="p1", type="add_prefix", prefix="x_")
    transformer, params = registry.validate_step(step)
    assert isinstance(transformer, AddPrefixTransformer)
    assert params.prefix == "x_"
    assert registry.names() == ["add_prefix"]
    descriptor = registry.list_descriptors()[0]
    assert descriptor["name"] == "add_prefix"
    assert "prefix" in descriptor["params_schema"]["properties"]


def test_invalid_params_raise_config_error() -> None:
    registry = TransformerRegistry()
    registry.register("add_prefix", AddPrefixTransformer)
    step = StepSpec(id="p1", type="add_prefix", prefix="")
    with pytest.raises(ConfigError, match="parameter error"):
        registry.validate_step(step)


def test_unknown_transformer_raises_config_error() -> None:
    registry = TransformerRegistry()
    with pytest.raises(ConfigError, match="unknown transformer"):
        registry.validate_step(StepSpec(id="x", type="nope"))