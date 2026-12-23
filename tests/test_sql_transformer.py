from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from spark_transform_framework.builtins import SqlParams, SqlTransformer
from spark_transform_framework.config import parse_pipeline
from spark_transform_framework.context import TransformContext
from spark_transform_framework.engine import PipelineEngine


def test_sql_params_requires_exactly_one_source():
    with pytest.raises(ValidationError):
        SqlParams()
    with pytest.raises(ValidationError):
        SqlParams(query="SELECT 1", sql_file="query.sql")
    with pytest.raises(ValidationError):
        SqlParams(query="SELECT 1", views={"bad name!": "txn"})


def test_sql_transformer_registers_views_and_runs_sql(spark):
    df = spark.createDataFrame(
        [("M1", 10), ("M1", 5), ("M2", 7)], "merchant string, amount int"
    )
    ctx = TransformContext(job="sql_unit", step_id="agg", spark=spark)
    params = SqlParams(
        query="""
        -- 多语句：先建临时视图，最后一条返回结果
        CREATE OR REPLACE TEMP VIEW m1_only AS SELECT * FROM input WHERE merchant = 'M1';
        SELECT merchant, SUM(amount) AS total FROM m1_only GROUP BY merchant
        """
    )
    out = SqlTransformer().transform({"source": df}, params, ctx)
    rows = out.collect()
    assert len(rows) == 1
    assert rows[0]["merchant"] == "M1"
    assert rows[0]["total"] == 15


def test_sql_file_and_extra_views(spark, tmp_path: Path):
    sql_file = tmp_path / "agg.sql"
    sql_file.write_text("SELECT * FROM lookup WHERE merchant = 'M2'", encoding="utf-8")
    left = spark.createDataFrame([("M2", 1)], "merchant string, amount int")
    lookup = spark.createDataFrame([("M1", "商超"), ("M2", "出行")], "merchant string, name string")
    ctx = TransformContext(job="sql_file", step_id="join_sql", spark=spark)
    params = SqlParams(sql_file=str(sql_file), views={"lookup": "merchants"})
    out = SqlTransformer().transform({"typed": left, "merchants": lookup}, params, ctx)
    rows = out.collect()
    assert [(r["merchant"], r["name"]) for r in rows] == [("M2", "出行")]


def test_sql_step_end_to_end(spark, tmp_path: Path):
    source = tmp_path / "txn.csv"
    source.write_text(
        "\n".join(
            [
                "txn_id,merchant_id,amount,status",
                "T1,M1,10.00,SUCCESS",
                "T2,M1,5.50,SUCCESS",
                "T3,M2,7.00,FAILED",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    spec = parse_pipeline(
        {
            "job": "sql_e2e",
            "spark": {"app_name": "sql_e2e", "shuffle_partitions": 2},
            "sources": {
                "txn": {
                    "type": "csv",
                    "path": str(source),
                    "options": {"header": True, "inferSchema": True},
                }
            },
            "transform": [
                {
                    "id": "summary",
                    "type": "sql",
                    "input": "txn",
                    "query": """
                        SELECT merchant_id,
                               COUNT(*) AS txn_cnt,
                               SUM(amount) AS total_amount
                        FROM txn
                        WHERE status = 'SUCCESS'
                        GROUP BY merchant_id
                    """,
                }
            ],
            "output": "summary",
            "sink": {"type": "parquet", "path": str(tmp_path / "out"), "mode": "overwrite"},
        }
    )
    engine = PipelineEngine(spark=spark)
    result = engine.run(spec)
    assert result.status == "success"
    assert result.output_rows == 1
    out = spark.read.parquet(str(tmp_path / "out")).collect()
    assert out[0]["merchant_id"] == "M1"
    assert out[0]["txn_cnt"] == 2
    assert float(out[0]["total_amount"]) == pytest.approx(15.5)
