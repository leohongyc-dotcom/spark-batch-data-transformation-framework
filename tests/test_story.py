from __future__ import annotations

from pathlib import Path
from typing import Any

from spark_transform_framework.config import parse_pipeline
from spark_transform_framework.story import build_story_from_spec


def test_build_story_from_spec_contains_profile_trace_quality_output(
    spark: Any, tmp_path: Path
) -> None:
    txn = tmp_path / "txn.csv"
    txn.write_text(
        "txn_id,merchant_id,amount,status\n"
        "T1,M1,12.50,SUCCESS\n"
        "T2,M2,30.00,SUCCESS\n"
        "T3,M2,-5.00,SUCCESS\n",
        encoding="utf-8",
    )
    merchants = tmp_path / "merchants.csv"
    merchants.write_text(
        "merchant_id,merchant_name,category\nM1,商户一,商超\nM2,商户二,出行\n",
        encoding="utf-8",
    )
    spec = parse_pipeline(
        {
            "job": "story_test",
            "spark": {"app_name": "story_test", "shuffle_partitions": 2},
            "sources": {
                "txn": {
                    "type": "csv",
                    "path": str(txn),
                    "options": {"header": True, "inferSchema": True},
                },
                "merchants": {
                    "type": "csv",
                    "path": str(merchants),
                    "options": {"header": True, "inferSchema": True},
                },
            },
            "transform": [
                {
                    "id": "valid",
                    "type": "filter",
                    "input": "txn",
                    "condition": "amount > 0",
                },
                {
                    "id": "joined",
                    "type": "join",
                    "left": "valid",
                    "right": "merchants",
                    "on": ["merchant_id"],
                    "how": "left",
                    "broadcast": True,
                },
                {
                    "id": "summary",
                    "type": "aggregate",
                    "input": "joined",
                    "group_by": ["merchant_id", "merchant_name"],
                    "aggs": [
                        {"name": "txn_cnt", "func": "count", "field": "*"},
                        {"name": "total_amount", "func": "sum", "field": "amount"},
                    ],
                },
            ],
            "quality": {
                "quarantine_path": str(tmp_path / "quarantine"),
                "rules": [
                    {"id": "unique_merchant", "type": "unique", "columns": ["merchant_id"]},
                    {"id": "positive_total", "type": "expression", "condition": "total_amount > 0"},
                ],
            },
            "sink": {"type": "parquet", "path": str(tmp_path / "sink"), "mode": "overwrite"},
        }
    )

    story = build_story_from_spec(spec, spark=spark, sample_rows=2)
    assert story["job"] == "story_test"
    assert story["run"]["status"] == "success"
    assert story["run"]["output_rows"] == 2
    assert story["environment"]["spark_version"]
    assert [profile["name"] for profile in story["sources"]] == ["txn", "merchants"]
    assert story["sources"][0]["rows"] == 3
    assert story["quality"]["clean_rows"] == 2
    assert story["output"]["rows"] == 2
    assert story["failure"] is None

    trace = {item["step_id"]: item for item in story["trace"]}
    assert trace["valid"]["input_rows"] == {"txn": 3}
    assert trace["valid"]["rows_out"] == 2
    assert trace["valid"]["dropped_rows"] == 1
    assert trace["joined"]["input_rows"] == {"valid": 2, "merchants": 2}
    assert "merchant_name" in trace["joined"]["schema_changes"]["added"]
    assert trace["summary"]["rows_out"] == 2
    assert "txn_cnt" in trace["summary"]["schema_changes"]["added"]
    assert "amount" in trace["summary"]["schema_changes"]["removed"]
    assert trace["summary"]["params"]["group_by"] == ["merchant_id", "merchant_name"]