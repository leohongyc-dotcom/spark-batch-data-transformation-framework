"""Example third-party Transformer plugin: mask a phone-like column."""

from __future__ import annotations

import json
from typing import Any

from pydantic import BaseModel, Field
from pyspark.sql import functions as F

from spark_transform_framework import Transformer, default_registry
from spark_transform_framework.context import TransformContext


class MaskPhoneParams(BaseModel):
    column: str = Field(min_length=1)
    keep_last: int = Field(default=4, ge=0)


class MaskPhoneTransformer(Transformer):
    """Mask all but the last N characters, e.g. 138****5678."""

    name = "mask_phone"
    params_model = MaskPhoneParams

    def transform(self, inputs: dict[str, Any], params: MaskPhoneParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        col = F.col(params.column)
        masked_length = F.greatest(F.length(col) - F.lit(params.keep_last), F.lit(0))
        masked = F.concat(
            F.repeat(F.lit("*"), masked_length),
            F.expr(f"RIGHT({params.column}, {params.keep_last})"),
        )
        return df.withColumn(params.column, masked)


if __name__ == "__main__":
    registry = default_registry()
    registry.register("mask_phone", MaskPhoneTransformer)
    print("registered:", ", ".join(registry.names()))
    descriptor = next(item for item in registry.list_descriptors() if item["name"] == "mask_phone")
    print(json.dumps(descriptor["params_schema"], ensure_ascii=False, indent=2))