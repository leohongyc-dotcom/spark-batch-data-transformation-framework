from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from spark_transform_framework.config import parse_pipeline
from spark_transform_framework.engine import PipelineEngine
from spark_transform_framework.errors import ConfigError, DataQualityError


def _write_csv(path: Path, header: str, rows: list[str]) -> str:
    path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")
    return str(path)


def _pipeline(tmp_path: Path, *, fail_on_error: bool = True, quality_expr: str = "total_amount > 0") -> Any:
    txn = _write_csv(
        tmp_path / "txn.csv",
        "txn_id,merchant_id,amount,status,ts",
        [
            "T1,M1,12.50,SUCCESS,2026-12-01 10:00:00",
            "T1,M1,12.50,SUCCESS,2026-12-01 10:00:00",  # duplicate txn_id
            "T2,M1,0,SUCCESS,2026-12-01 10:00:00",       # zero amount filtered out
            "T3,M2,-5,SUCCESS,2026-12-01 10:00:00",      # negative filtered out
            "T4,M2,20,FAILED,2026-12-01 10:00:00",       # failed status filtered out
            "T5,M3,30.00,SUCCESS,2026-12-02 10:00:00",
        ],
    )
    merchants = _write_csv(
        tmp_path / "merchants.csv",
        "merchant_id,merchant_name,category",
        ["M1,商户一,商超", "M2,商户二,出行", "M3,商户三,餐饮"],
    )
    return parse_pipeline(
        {
            "job": "engine_test",
            "spark": {"app_name": "engine_test", "shuffle_partitions": 2},
            "sources": {
                "txn": {"type": "csv", "path": txn, "options": {"header": True, "inferSchema": True}},
                "merchants": {
                    "type": "csv",
                    "path": merchants,
                    "options": {"header": True, "inferSchema": True},
                },
            },
            "transform": [
                {"id": "dedup", "type": "deduplicate", "input": "txn", "subset": ["txn_id"]},
                {
                    "id": "valid",
                    "type": "filter",
                    "input": "dedup",
                    "condition": "CAST(amount AS DECIMAL(12,2)) > 0 AND status = 'SUCCESS'",
                },
                {"id": "typed", "type": "cast", "columns": {"amount": "decimal(12,2)"}},
                {
                    "id": "joined",
                    "type": "join",
                    "left": "typed",
                    "right": "merchants",
                    "on": ["merchant_id"],
                    "how": "left",
                    "broadcast": True,
                },
                {
                    "id": "summary",
                    "type": "aggregate",
                    "group_by": ["merchant_id", "merchant_name"],
                    "aggs": [
                        {"name": "txn_cnt", "func": "count", "field": "*"},
                        {"name": "total_amount", "func": "sum", "field": "amount"},
                    ],
                },
            ],
            "quality": {
                "quarantine_path": str(tmp_path / "quarantine"),
                "fail_on_error": fail_on_error,
                "rules": [
                    {"id": "required", "type": "not_null", "columns": ["merchant_id", "txn_cnt"]},
                    {"id": "unique_merchant", "type": "unique", "columns": ["merchant_id"]},
                    {"id": "positive", "type": "expression", "condition": quality_expr},
                ],
            },
            "sink": {"type": "parquet", "path": str(tmp_path / "sink"), "mode": "overwrite"},
        }
    )


def test_engine_end_to_end_with_lineage_and_runs(spark: Any, tmp_path: Path) -> None:
    spec = _pipeline(tmp_path)
    engine = PipelineEngine(
        spark=spark,
        runs_dir=tmp_path / "runs",
        lineage_dir=tmp_path / "lineage",
    )
    result = engine.run(spec)
    assert result.status == "success"
    assert result.output_rows == 2
    assert result.quality is not None
    assert result.quality["quarantined_rows"] == 0

    sink_df = spark.read.parquet(str(tmp_path / "sink"))
    rows = {row["merchant_id"]: row for row in sink_df.collect()}
    assert set(rows) == {"M1", "M3"}
    assert rows["M1"]["txn_cnt"] == 1
    assert str(rows["M1"]["total_amount"]) == "12.50"
    assert rows["M3"]["txn_cnt"] == 1

    assert [step.step_id for step in result.steps] == ["dedup", "valid", "typed", "joined", "summary"]
    assert result.lineage
    events = [event["event"] for event in result.lineage]
    assert "step_completed" in events and "quality_checked" in events and "sink_written" in events

    assert (tmp_path / "runs" / f"{result.run_id}.json").exists()
    saved = json.loads((tmp_path / "runs" / f"{result.run_id}.json").read_text(encoding="utf-8"))
    assert saved["status"] == "success"
    lineage_file = tmp_path / "lineage" / f"{result.run_id}.jsonl"
    assert lineage_file.exists()
    assert len(lineage_file.read_text(encoding="utf-8").splitlines()) >= 5


def test_collect_step_stats_records_rows_and_schemas(spark: Any, tmp_path: Path) -> None:
    spec = _pipeline(tmp_path)
    spec.spark.collect_step_stats = True
    engine = PipelineEngine(spark=spark, runs_dir=tmp_path / "runs")
    result = engine.run(spec)

    assert [source.name for source in result.sources] == ["txn", "merchants"]
    assert result.sources[0].rows == 6
    assert result.sources[1].rows == 3
    assert result.sources[0].schema

    steps = {step.step_id: step for step in result.steps}
    assert steps["dedup"].input_rows == {"txn": 6}
    assert steps["dedup"].rows_out == 5
    assert steps["valid"].input_rows == {"dedup": 5}
    assert steps["valid"].rows_out == 2
    assert steps["joined"].input_rows == {"typed": 2, "merchants": 3}
    assert steps["joined"].rows_out == 2
    assert steps["summary"].rows_out == 2
    assert steps["summary"].schema is not None
    assert steps["summary"].materialize_ms is not None

    saved = json.loads((tmp_path / "runs" / f"{result.run_id}.json").read_text(encoding="utf-8"))
    assert saved["sources"][0]["rows"] == 6
    assert saved["steps"][0]["rows_out"] == 5
    assert "schema" in saved["steps"][0]


def test_quality_failure_blocks_sink_and_writes_quarantine(spark: Any, tmp_path: Path) -> None:
    spec = _pipeline(tmp_path, fail_on_error=True, quality_expr="total_amount > 1000")
    engine = PipelineEngine(spark=spark)
    with pytest.raises(DataQualityError) as exc_info:
        engine.run(spec)
    assert exc_info.value.metrics["quarantined_rows"] == 2
    assert (tmp_path / "quarantine").exists()
    assert not (tmp_path / "sink").exists()
    quarantine_rows = spark.read.parquet(str(tmp_path / "quarantine")).count()
    assert quarantine_rows == 2


def test_warn_only_failure_keeps_clean_rows(spark: Any, tmp_path: Path) -> None:
    spec = _pipeline(tmp_path, fail_on_error=False, quality_expr="total_amount > 1000")
    engine = PipelineEngine(spark=spark)
    # All rows violate the error rule, so with fail_on_error=false we still write
    # quarantine, but clean output has 0 rows and the sink is created.
    result = engine.run(spec)
    assert result.status == "success"
    assert result.output_rows == 0
    assert result.quality is not None
    assert result.quality["has_errors"] is True
    assert (tmp_path / "sink").exists()


def test_invalid_transformer_fails_before_spark(spark: Any, tmp_path: Path) -> None:
    spec = parse_pipeline(
        {
            "job": "bad",
            "source": {"type": "csv", "path": str(tmp_path / "none.csv")},
            "transform": [{"id": "x", "type": "unknown_type"}],
            "sink": {"type": "parquet", "path": str(tmp_path / "out")},
        }
    )
    engine = PipelineEngine(spark=spark)
    with pytest.raises(ConfigError, match="unknown transformer"):
        engine.run(spec)