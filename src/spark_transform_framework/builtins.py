"""Built-in transformers shipped with the framework.

Each transformer declares a Pydantic ``params_model``. The registry validates
step parameters against that model before Spark is started, giving users fast
feedback instead of failing midway through a cluster job.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator
from pyspark.sql import Window
from pyspark.sql import functions as F

from .context import TransformContext
from .errors import ConfigError
from .registry import Transformer


class _StrictParams(BaseModel):
    model_config = ConfigDict(extra="forbid")


def _require_columns(df: Any, columns: list[str], ctx: TransformContext) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ConfigError(
            f"step {ctx.step_id!r}: columns not found: {missing}; available columns: {df.columns}"
        )


# ---------------------------------------------------------------------------
# filter / select / column manipulation
# ---------------------------------------------------------------------------
class FilterParams(_StrictParams):
    condition: str = Field(min_length=1, description="Spark SQL boolean expression")


class FilterTransformer(Transformer):
    """过滤行：使用 Spark SQL 表达式（例如 amount > 0 AND status = 'SUCCESS'）。"""

    name = "filter"
    params_model = FilterParams

    def transform(self, inputs: dict[str, Any], params: FilterParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        return df.filter(F.expr(params.condition))


class SelectParams(_StrictParams):
    columns: list[str] = Field(min_length=1, description="Columns to keep, in order")


class SelectTransformer(Transformer):
    """选择并重排字段。"""

    name = "select"
    params_model = SelectParams

    def transform(self, inputs: dict[str, Any], params: SelectParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        _require_columns(df, params.columns, ctx)
        return df.select(*params.columns)


class CastParams(_StrictParams):
    columns: dict[str, str] = Field(min_length=1, description="column -> Spark SQL data type")


class CastTransformer(Transformer):
    """类型转换（例如把字符串金额转成 decimal(12,2)）。"""

    name = "cast"
    params_model = CastParams

    def transform(self, inputs: dict[str, Any], params: CastParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        _require_columns(df, list(params.columns), ctx)
        for column, dtype in params.columns.items():
            df = df.withColumn(column, F.col(column).cast(dtype))
        return df


class RenameParams(_StrictParams):
    columns: dict[str, str] = Field(min_length=1, description="old column name -> new column name")


class RenameTransformer(Transformer):
    """重命名字段。"""

    name = "rename"
    params_model = RenameParams

    def transform(self, inputs: dict[str, Any], params: RenameParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        _require_columns(df, list(params.columns), ctx)
        for old, new in params.columns.items():
            df = df.withColumnRenamed(old, new)
        return df


class DropColumnsParams(_StrictParams):
    columns: list[str] = Field(min_length=1)


class DropColumnsTransformer(Transformer):
    """删除字段。"""

    name = "drop_columns"
    params_model = DropColumnsParams

    def transform(self, inputs: dict[str, Any], params: DropColumnsParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        _require_columns(df, params.columns, ctx)
        return df.drop(*params.columns)


class WithColumnParams(_StrictParams):
    name: str = Field(min_length=1)
    expression: str = Field(min_length=1, description="Spark SQL expression")


class WithColumnTransformer(Transformer):
    """新增/覆盖字段：expression 使用 Spark SQL 表达式。"""

    name = "with_column"
    params_model = WithColumnParams

    def transform(self, inputs: dict[str, Any], params: WithColumnParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        return df.withColumn(params.name, F.expr(params.expression))


# ---------------------------------------------------------------------------
# deduplicate / join / aggregate
# ---------------------------------------------------------------------------
class DeduplicateParams(_StrictParams):
    subset: list[str] | None = Field(default=None, description="Key columns; None means whole row")
    order_by: str | None = Field(default=None, description="Keep first row per key ordered by e.g. 'txn_ts DESC'")

    @model_validator(mode="after")
    def _check_order_requires_subset(self) -> "DeduplicateParams":
        if self.order_by and not self.subset:
            raise ValueError("order_by requires subset key columns")
        return self


def _parse_order(expression: str) -> Any:
    parts = expression.strip().split()
    if len(parts) == 1:
        return F.col(parts[0]).asc()
    if len(parts) == 2 and parts[1].lower() in {"asc", "desc"}:
        column = F.col(parts[0])
        return column.desc() if parts[1].lower() == "desc" else column.asc()
    raise ConfigError(f"unsupported order_by expression: {expression!r}; expected 'column [asc|desc]'")


class DeduplicateTransformer(Transformer):
    """去重：可按 key 保留最新/第一条记录，也可整行去重。"""

    name = "deduplicate"
    params_model = DeduplicateParams

    def transform(self, inputs: dict[str, Any], params: DeduplicateParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        if params.subset:
            _require_columns(df, params.subset, ctx)
            if params.order_by:
                order_col = _parse_order(params.order_by)
                order_column_name = params.order_by.strip().split()[0]
                _require_columns(df, [order_column_name], ctx)
                window = Window.partitionBy(*params.subset).orderBy(order_col)
                return (
                    df.withColumn("_stf_rn", F.row_number().over(window))
                    .filter(F.col("_stf_rn") == 1)
                    .drop("_stf_rn")
                )
            return df.dropDuplicates(params.subset)
        return df.dropDuplicates()


class JoinParams(_StrictParams):
    left: str = Field(min_length=1, description="Left input name (source alias or step id)")
    right: str = Field(min_length=1, description="Right input name (source alias or step id)")
    on: list[str] = Field(min_length=1, description="Join key columns")
    how: Literal["inner", "left", "right", "full", "left_semi", "left_anti"] = "inner"
    broadcast: bool = False
    broadcast_side: Literal["right", "left"] = "right"

    @field_validator("on", mode="before")
    @classmethod
    def _normalise_on(cls, value: Any) -> Any:
        if isinstance(value, str):
            return [value]
        return value

    @model_validator(mode="after")
    def _check_distinct_inputs(self) -> "JoinParams":
        if self.left == self.right:
            raise ValueError("left and right must be different inputs")
        return self


class JoinTransformer(Transformer):
    """关联两个输入；支持 broadcast 提示（适合小维表）。"""

    name = "join"
    params_model = JoinParams

    def resolve_inputs(self, step: Any, default_input: str | None) -> list[str]:
        left = step.params.get("left")
        right = step.params.get("right")
        if not isinstance(left, str) or not isinstance(right, str):
            raise ConfigError(f"step {step.id!r} (join) requires string 'left' and 'right' inputs")
        return [left, right]

    def transform(self, inputs: dict[str, Any], params: JoinParams, ctx: TransformContext) -> Any:
        left_df = inputs[params.left]
        right_df = inputs[params.right]
        _require_columns(left_df, params.on, ctx)
        _require_columns(right_df, params.on, ctx)
        if params.broadcast:
            if params.broadcast_side == "right":
                right_df = F.broadcast(right_df)
            else:
                left_df = F.broadcast(left_df)
        return left_df.join(right_df, on=params.on, how=params.how)


class AggSpec(_StrictParams):
    name: str = Field(min_length=1)
    func: Literal["count", "sum", "avg", "min", "max", "count_distinct"]
    field: str = "*"


class AggregateParams(_StrictParams):
    group_by: list[str] = Field(default_factory=list)
    aggs: list[AggSpec] = Field(min_length=1)


class AggregateTransformer(Transformer):
    """分组聚合：group_by + 多个聚合指标。"""

    name = "aggregate"
    params_model = AggregateParams

    def transform(self, inputs: dict[str, Any], params: AggregateParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        _require_columns(df, params.group_by, ctx)
        field_columns = [
            agg.field for agg in params.aggs if agg.func != "count" and agg.field not in {"", "*"}
        ]
        _require_columns(df, field_columns, ctx)

        expressions = []
        for agg in params.aggs:
            if agg.func == "count":
                column = F.lit(1) if agg.field in {"", "*"} else F.col(agg.field)
                expr = F.count(column)
            elif agg.func == "count_distinct":
                expr = F.countDistinct(F.col(agg.field))
            elif agg.func == "sum":
                expr = F.sum(F.col(agg.field))
            elif agg.func == "avg":
                expr = F.avg(F.col(agg.field))
            elif agg.func == "min":
                expr = F.min(F.col(agg.field))
            else:
                expr = F.max(F.col(agg.field))
            expressions.append(expr.alias(agg.name))

        if params.group_by:
            return df.groupBy(*params.group_by).agg(*expressions)
        return df.agg(*expressions)


# ---------------------------------------------------------------------------
# partition / limit
# ---------------------------------------------------------------------------
class RepartitionParams(_StrictParams):
    num_partitions: int = Field(ge=1)
    columns: list[str] = Field(default_factory=list)
    coalesce: bool = False


class RepartitionTransformer(Transformer):
    """调整分区数；可指定分区键，coalesce=true 时减少小文件。"""

    name = "repartition"
    params_model = RepartitionParams

    def transform(self, inputs: dict[str, Any], params: RepartitionParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        _require_columns(df, params.columns, ctx)
        if params.coalesce:
            return df.coalesce(params.num_partitions)
        if params.columns:
            return df.repartition(params.num_partitions, *params.columns)
        return df.repartition(params.num_partitions)


class LimitParams(_StrictParams):
    n: int = Field(ge=1)


class LimitTransformer(Transformer):
    """截取前 N 行。"""

    name = "limit"
    params_model = LimitParams

    def transform(self, inputs: dict[str, Any], params: LimitParams, ctx: TransformContext) -> Any:
        df = next(iter(inputs.values()))
        return df.limit(params.n)


# ---------------------------------------------------------------------------
# sql: full Spark SQL statements (not just expressions)
# ---------------------------------------------------------------------------
class SqlParams(_StrictParams):
    query: str | None = Field(
        default=None,
        description="SQL 文本；可用多条语句，用分号分隔，最后一条必须返回结果集",
    )
    sql_file: str | None = Field(default=None, description="从 .sql 文件读取，语义同 query")
    views: dict[str, str] = Field(
        default_factory=dict,
        description="额外视图：视图名 -> 输入别名/上游 step id",
    )

    @model_validator(mode="after")
    def _check_sql_source(self) -> "SqlParams":
        if bool(self.query) == bool(self.sql_file):
            raise ValueError("exactly one of 'query' or 'sql_file' must be provided")
        return self

    @model_validator(mode="after")
    def _check_view_names(self) -> "SqlParams":
        for view in self.views:
            if not _VIEW_RE.match(view):
                raise ValueError(f"view name {view!r} is invalid; use letters, digits and underscore")
        return self


_VIEW_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _split_sql_statements(text: str) -> list[str]:
    """Split on ';' after dropping '--' comment lines (good enough for pipeline SQL)."""
    body = "\n".join(line for line in text.splitlines() if not line.strip().startswith("--"))
    return [statement.strip() for statement in body.split(";") if statement.strip()]


class SqlTransformer(Transformer):
    """执行整段 Spark SQL：把上游输入注册成临时视图，再跑 SQL（支持多语句，最后一条返回结果）。"""

    name = "sql"
    params_model = SqlParams

    def transform(self, inputs: dict[str, Any], params: SqlParams, ctx: TransformContext) -> Any:
        spark = ctx.spark
        if spark is None:
            raise ConfigError(f"step {ctx.step_id!r} (sql) requires an active SparkSession")

        text = params.query
        if text is None:
            path = Path(params.sql_file).expanduser()
            if not path.is_absolute():
                path = Path.cwd() / path
            if not path.exists():
                raise ConfigError(f"step {ctx.step_id!r} (sql): sql_file not found: {path}")
            text = path.read_text(encoding="utf-8")

        statements = _split_sql_statements(text)
        if not statements:
            raise ConfigError(f"step {ctx.step_id!r} (sql): no SQL statements found")

        for name, df in inputs.items():
            df.createOrReplaceTempView(name)
        if len(inputs) == 1:
            next(iter(inputs.values())).createOrReplaceTempView("input")
        for view, source in params.views.items():
            if source not in inputs:
                raise ConfigError(
                    f"step {ctx.step_id!r} (sql): view {view!r} references unknown input {source!r}; "
                    f"available inputs: {', '.join(inputs)}"
                )
            inputs[source].createOrReplaceTempView(view)

        for statement in statements[:-1]:
            spark.sql(statement)
        return spark.sql(statements[-1])


BUILTIN_TRANSFORMERS: dict[str, type[Transformer]] = {
    "filter": FilterTransformer,
    "select": SelectTransformer,
    "cast": CastTransformer,
    "rename": RenameTransformer,
    "drop_columns": DropColumnsTransformer,
    "with_column": WithColumnTransformer,
    "deduplicate": DeduplicateTransformer,
    "join": JoinTransformer,
    "aggregate": AggregateTransformer,
    "repartition": RepartitionTransformer,
    "limit": LimitTransformer,
    "sql": SqlTransformer,
}