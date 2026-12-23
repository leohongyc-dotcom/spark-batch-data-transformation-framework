"""Typed pipeline specification models (Pydantic v2).

A pipeline is intentionally declarative: sources, ordered transformation steps,
data quality rules and a sink. Plugin-specific parameters live alongside the
common step fields and are validated by each transformer's ``params_model``.
"""

from __future__ import annotations

import re
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class SparkConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    app_name: str = "spark-batch-data-transformation-framework"
    master: str | None = None
    shuffle_partitions: int | None = Field(default=None, ge=1)
    conf: dict[str, str] = Field(default_factory=dict)
    log_level: Literal["ALL", "DEBUG", "ERROR", "FATAL", "INFO", "OFF", "TRACE", "WARN"] = "WARN"
    count_output_rows: bool = True
    # Opt-in profiling: materialize/cache each step and record row counts and
    # output schemas in the run report. Useful for demos and data-story export;
    # leave off for large production jobs to avoid extra actions/cache pressure.
    collect_step_stats: bool = False

    @field_validator("conf", mode="before")
    @classmethod
    def _stringify_conf(cls, value: Any) -> Any:
        if value is None:
            return {}
        if not isinstance(value, dict):
            raise ValueError("spark.conf must be a mapping of key -> value")
        return {str(k): str(v).lower() if isinstance(v, bool) else str(v) for k, v in value.items()}


class SourceSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["csv", "parquet", "json"]
    path: str = Field(min_length=1)
    options: dict[str, Any] = Field(default_factory=dict)


class SinkSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    type: Literal["csv", "parquet", "json"]
    path: str = Field(min_length=1)
    mode: Literal["overwrite", "append", "error", "ignore", "overwrite_partitions"] = "overwrite"
    partition_by: list[str] = Field(default_factory=list)
    options: dict[str, Any] = Field(default_factory=dict)
    # 原子落盘：先写同级 __staging__ 目录，成功后再替换正式目录，失败时正式目录保持上一次的完整结果。
    atomic_write: bool = Field(
        default=False,
        description="write to a sibling __staging__ path first, then swap (overwrite mode, local paths)",
    )


class IdempotencySpec(BaseModel):
    """重跑语义：同一个幂等键 + 同一份配置，第二次提交直接跳过（或强制重跑）。"""

    model_config = ConfigDict(extra="forbid")

    key: str = Field(
        min_length=1,
        description="幂等键，通常来自调度系统（业务日期、批次号），支持 ${ENV} 插值",
    )
    strategy: Literal["skip", "rerun"] = Field(
        default="skip",
        description="skip: 已成功的同键运行不再执行；rerun: 只记录键，不做跳过",
    )
    ledger_path: str | None = Field(
        default=None,
        description="运行台账路径，默认 <runs_dir>/ledger.jsonl",
    )


class LineageSpec(BaseModel):
    """血缘输出格式。internal 为框架自有 JSONL，openlineage 为 OpenLineage RunEvent。"""

    model_config = ConfigDict(extra="forbid")

    format: Literal["internal", "openlineage", "both"] = "both"
    namespace: str = Field(default="stf.batch", min_length=1)


class StepSpec(BaseModel):
    """One transformation step.

    Common fields (``id``, ``type``, ``input``, ``cache`` ...) are typed here;
    transformer-specific parameters are kept as extras and validated against
    the registered transformer's Pydantic param model.
    """

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    id: str
    type: str = Field(min_length=1)
    input: str | None = None
    inputs: list[str] | None = None
    cache: bool = False
    description: str | None = None

    @field_validator("id")
    @classmethod
    def _valid_id(cls, value: str) -> str:
        if not _IDENTIFIER_RE.match(value):
            raise ValueError(
                f"step id {value!r} is invalid; use letters, digits and underscore, starting with a letter/underscore"
            )
        return value

    @property
    def params(self) -> dict[str, Any]:
        """Transformer-specific parameters (Pydantic extras)."""
        return dict(self.model_extra or {})


class QualityRuleSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: str | None = None
    type: Literal[
        "not_null",
        "unique",
        "range",
        "accepted_values",
        "expression",
        "row_count",
    ]
    severity: Literal["error", "warn"] = "error"
    columns: list[str] | None = None
    column: str | None = None
    min: float | int | None = None
    max: float | int | None = None
    values: list[Any] | None = None
    condition: str | None = None
    min_rows: int | None = Field(default=None, ge=0)
    max_rows: int | None = Field(default=None, ge=0)


class QualitySpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    rules: list[QualityRuleSpec] = Field(default_factory=list)
    quarantine_path: str | None = None
    quarantine_format: Literal["parquet", "csv"] = "parquet"
    fail_on_error: bool = True


class PipelineSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job: str = Field(min_length=1)
    description: str | None = None
    version: str = "1.0"

    spark: SparkConfig = Field(default_factory=SparkConfig)
    source: SourceSpec | None = None
    sources: dict[str, SourceSpec] = Field(default_factory=dict)
    transform: list[StepSpec] = Field(default_factory=list)
    output: str | None = None
    quality: QualitySpec = Field(default_factory=QualitySpec)
    sink: SinkSpec
    idempotency: IdempotencySpec | None = None
    lineage: LineageSpec = Field(default_factory=LineageSpec)

    @field_validator("job")
    @classmethod
    def _valid_job(cls, value: str) -> str:
        if not re.match(r"^[A-Za-z0-9_.-]+$", value):
            raise ValueError("job must contain only letters, digits, underscore, dash or dot")
        return value

    @field_validator("quality", mode="before")
    @classmethod
    def _quality_as_list(cls, value: Any) -> Any:
        # Allow shorthand: quality: [ {type: not_null, ...} ]
        if isinstance(value, list):
            return {"rules": value}
        return value

    def resolved_sources(self) -> dict[str, SourceSpec]:
        merged = dict(self.sources)
        if self.source is not None:
            if "source" in merged:
                raise ValueError("source alias 'source' conflicts with sources mapping")
            merged["source"] = self.source
        return merged

    @model_validator(mode="after")
    def _validate_names_and_output(self) -> "PipelineSpec":
        sources = self.resolved_sources()
        if not sources:
            raise ValueError("at least one source is required (source or sources)")
        for name in sources:
            if not _IDENTIFIER_RE.match(name):
                raise ValueError(f"source alias {name!r} is invalid")

        step_ids: set[str] = set()
        for step in self.transform:
            if step.id in step_ids:
                raise ValueError(f"duplicate step id: {step.id}")
            if step.id in sources:
                raise ValueError(f"step id {step.id!r} conflicts with a source alias")
            step_ids.add(step.id)

        if self.output is not None and self.output not in step_ids and self.output not in sources:
            raise ValueError(f"output {self.output!r} is not a step id or source alias")

        if self.output is None and not self.transform:
            if len(sources) != 1:
                raise ValueError("when there are no transform steps, specify output or use a single source")
        return self