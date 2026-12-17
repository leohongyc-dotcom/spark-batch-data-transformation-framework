from __future__ import annotations

from typing import Any

import pytest
from pyspark.sql import functions as F

from spark_transform_framework.builtins import (
    AggregateParams,
    AggregateTransformer,
    CastParams,
    CastTransformer,
    DeduplicateParams,
    DeduplicateTransformer,
    DropColumnsParams,
    DropColumnsTransformer,
    FilterParams,
    FilterTransformer,
    JoinParams,
    JoinTransformer,
    LimitParams,
    LimitTransformer,
    RenameParams,
    RenameTransformer,
    SelectParams,
    SelectTransformer,
    WithColumnParams,
    WithColumnTransformer,
)
from spark_transform_framework.context import TransformContext
from spark_transform_framework.errors import ConfigError


@pytest.fixture()
def df(spark: Any) -> Any:
    return spark.createDataFrame(
        [
            ("A1", "C1", "10.50", "SUCCESS", "2026-12-02 10:00:00"),
            ("A2", "C1", "20.00", "SUCCESS", "2026-12-01 10:00:00"),
            ("A3", "C2", "-5.00", "SUCCESS", "2026-12-01 09:00:00"),
        ],
        ["txn_id", "cust_id", "amount", "status", "txn_ts"],
    )


@pytest.fixture()
def ctx() -> TransformContext:
    return TransformContext(job="test", step_id="step")


def test_filter_and_cast(df: Any, ctx: TransformContext) -> None:
    filtered = FilterTransformer().transform({"in": df}, FilterParams(condition="status = 'SUCCESS'"), ctx)
    assert filtered.count() == 3
    casted = CastTransformer().transform(
        {"in": filtered}, CastParams(columns={"amount": "decimal(12,2)"}), ctx
    )
    assert str(casted.schema["amount"].dataType) == "DecimalType(12,2)"
    assert casted.agg(F.sum("amount")).collect()[0][0] == pytest.approx(25.5)


def test_select_rename_drop_with_column(df: Any, ctx: TransformContext) -> None:
    selected = SelectTransformer().transform({"in": df}, SelectParams(columns=["txn_id", "amount"]), ctx)
    assert selected.columns == ["txn_id", "amount"]
    renamed = RenameTransformer().transform(
        {"in": df}, RenameParams(columns={"txn_id": "id"}), ctx
    )
    assert "id" in renamed.columns
    dropped = DropColumnsTransformer().transform(
        {"in": renamed}, DropColumnsParams(columns=["txn_ts", "status"]), ctx
    )
    assert "txn_ts" not in dropped.columns and "id" in dropped.columns
    enriched = WithColumnTransformer().transform(
        {"in": df}, WithColumnParams(name="amount_num", expression="CAST(amount AS DECIMAL(12,2))"), ctx
    )
    assert str(enriched.schema["amount_num"].dataType) == "DecimalType(12,2)"


def test_join_broadcast_and_aggregate(df: Any, ctx: TransformContext) -> None:
    customers = df.sparkSession.createDataFrame(
        [("C1", "零售"), ("C2", "财富")], ["cust_id", "segment"]
    )
    joined = JoinTransformer().transform(
        {"txn": df, "customers": customers},
        JoinParams(left="txn", right="customers", on=["cust_id"], how="left", broadcast=True),
        ctx,
    )
    assert joined.count() == 3
    assert "segment" in joined.columns
    agg = AggregateTransformer().transform(
        {"in": joined},
        AggregateParams(
            group_by=["cust_id"],
            aggs=[
                {"name": "txn_cnt", "func": "count", "field": "*"},
                {"name": "total_amount", "func": "sum", "field": "amount"},
            ],
        ),
        ctx,
    )
    rows = {row["cust_id"]: row for row in agg.collect()}
    assert rows["C1"]["txn_cnt"] == 2
    assert float(rows["C1"]["total_amount"]) == pytest.approx(30.5)


def test_deduplicate_keeps_latest(df: Any, ctx: TransformContext) -> None:
    deduped = DeduplicateTransformer().transform(
        {"in": df},
        DeduplicateParams(subset=["cust_id"], order_by="txn_ts DESC"),
        ctx,
    )
    rows = {row["cust_id"]: row for row in deduped.collect()}
    assert rows["C1"]["txn_id"] == "A1"  # 2026-12-02 is newer than 2026-12-01
    assert deduped.count() == 2


def test_limit_and_repartition(df: Any, ctx: TransformContext) -> None:
    limited = LimitTransformer().transform({"in": df}, LimitParams(n=2), ctx)
    assert limited.count() == 2


def test_missing_column_raises_config_error(df: Any, ctx: TransformContext) -> None:
    with pytest.raises(ConfigError, match="columns not found"):
        SelectTransformer().transform({"in": df}, SelectParams(columns=["nope"]), ctx)