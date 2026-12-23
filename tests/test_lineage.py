from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from spark_transform_framework.config import parse_pipeline
from spark_transform_framework.engine import PipelineEngine
from spark_transform_framework.errors import DataQualityError


def _spec(tmp_path: Path, *, lineage_format: str = "both", bad_rule: bool = False) -> Any:
    source = tmp_path / "txn.csv"
    if not source.exists():
        source.write_text(
            "\n".join(
                [
                    "txn_id,merchant_id,amount,status",
                    "T1,M1,10.00,SUCCESS",
                    "T2,M2,5.00,SUCCESS",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
    rules = [{"id": "amount_positive", "type": "expression", "condition": "amount > 0"}]
    if bad_rule:
        rules.append(
            {"id": "never_true", "type": "expression", "condition": "amount > 1000", "severity": "error"}
        )
    return parse_pipeline(
        {
            "job": "lineage_job",
            "spark": {
                "app_name": "lineage_job",
                "shuffle_partitions": 2,
                "collect_step_stats": True,
            },
            "lineage": {"format": lineage_format, "namespace": "stf.test"},
            "sources": {
                "txn": {
                    "type": "csv",
                    "path": str(source),
                    "options": {"header": True, "inferSchema": True},
                }
            },
            "transform": [
                {"id": "typed", "type": "cast", "columns": {"amount": "decimal(12,2)"}},
                {"id": "out", "type": "select", "columns": ["txn_id", "merchant_id", "amount"]},
            ],
            "output": "out",
            "quality": {"rules": rules, "fail_on_error": True},
            "sink": {"type": "parquet", "path": str(tmp_path / "sink"), "mode": "overwrite"},
        }
    )


def _read_jsonl(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def test_openlineage_events_are_written(spark, tmp_path: Path):
    engine = PipelineEngine(spark=spark, runs_dir=tmp_path / "runs", lineage_dir=tmp_path / "lineage")
    result = engine.run(_spec(tmp_path))
    assert result.status == "success"

    internal = tmp_path / "lineage" / f"{result.run_id}.jsonl"
    ol = tmp_path / "lineage" / f"{result.run_id}.openlineage.jsonl"
    assert internal.exists()
    assert ol.exists()

    events = _read_jsonl(ol)
    assert [event["eventType"] for event in events] == ["START", "COMPLETE"]
    start, complete = events
    assert start["producer"].startswith("https://github.com/leohongyc-dotcom/")
    assert start["job"]["namespace"] == "stf.test"
    assert start["job"]["name"] == "lineage_job"
    assert start["run"]["runId"] == complete["run"]["runId"]
    assert start["inputs"][0]["namespace"] == "file"
    assert start["inputs"][0]["facets"]["dataSource"]["name"] == "CSV"
    assert complete["outputs"][0]["name"].endswith("sink")
    assert complete["outputs"][0]["facets"]["outputStatistics"]["rowCount"] == 2
    assert "dataQualityMetrics" in complete["outputs"][0]["outputFacets"]
    assert "schema" in complete["outputs"][0]["facets"]


def test_openlineage_only_mode_skips_internal_log(spark, tmp_path: Path):
    engine = PipelineEngine(spark=spark, runs_dir=tmp_path / "runs", lineage_dir=tmp_path / "lineage")
    result = engine.run(_spec(tmp_path, lineage_format="openlineage"))
    assert result.status == "success"
    assert not (tmp_path / "lineage" / f"{result.run_id}.jsonl").exists()
    assert (tmp_path / "lineage" / f"{result.run_id}.openlineage.jsonl").exists()


def test_failed_run_emits_fail_event(spark, tmp_path: Path):
    engine = PipelineEngine(spark=spark, runs_dir=tmp_path / "runs", lineage_dir=tmp_path / "lineage")
    with pytest.raises(DataQualityError):
        engine.run(_spec(tmp_path, bad_rule=True))

    ol_files = list((tmp_path / "lineage").glob("*.openlineage.jsonl"))
    assert len(ol_files) == 1
    events = _read_jsonl(ol_files[0])
    assert events[-1]["eventType"] == "FAIL"
    assert events[-1]["error"]["message"].startswith("data quality checks failed")
