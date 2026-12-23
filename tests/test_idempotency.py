from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from spark_transform_framework.config import parse_pipeline
from spark_transform_framework.engine import PipelineEngine


def _spec(tmp_path: Path, *, key: str = "2026-12-22", strategy: str = "skip", atomic: bool = False) -> Any:
    source = tmp_path / "txn.csv"
    if not source.exists():
        source.write_text(
            "\n".join(
                [
                    "txn_id,merchant_id,amount,status",
                    "T1,M1,10.00,SUCCESS",
                    "T2,M1,5.00,SUCCESS",
                    "T3,M2,7.00,FAILED",
                ]
            )
            + "\n",
            encoding="utf-8",
        )
    return parse_pipeline(
        {
            "job": "idem_job",
            "spark": {"app_name": "idem_job", "shuffle_partitions": 2},
            "sources": {
                "txn": {
                    "type": "csv",
                    "path": str(source),
                    "options": {"header": True, "inferSchema": True},
                }
            },
            "transform": [
                {"id": "valid", "type": "filter", "condition": "status = 'SUCCESS'"},
                {"id": "typed", "type": "cast", "columns": {"amount": "decimal(12,2)"}},
                {"id": "out", "type": "select", "columns": ["txn_id", "merchant_id", "amount"]},
            ],
            "output": "out",
            "idempotency": {"key": key, "strategy": strategy},
            "sink": {
                "type": "parquet",
                "path": str(tmp_path / "sink"),
                "mode": "overwrite",
                "atomic_write": atomic,
            },
        }
    )


def _engine(spark: Any, tmp_path: Path) -> PipelineEngine:
    return PipelineEngine(
        spark=spark,
        runs_dir=tmp_path / "runs",
        lineage_dir=tmp_path / "lineage",
    )


def test_same_key_is_skipped_without_touching_sink(spark, tmp_path: Path):
    engine = _engine(spark, tmp_path)
    first = engine.run(_spec(tmp_path))
    assert first.status == "success"

    part_files = sorted((tmp_path / "sink").glob("*.parquet"))
    mtimes = [p.stat().st_mtime_ns for p in part_files]

    second = engine.run(_spec(tmp_path))
    assert second.status == "skipped"
    assert second.idempotent_skip is True
    assert second.previous_run_id == first.run_id
    assert second.sink_path == str(tmp_path / "sink")
    # sink 没被重写
    assert [p.stat().st_mtime_ns for p in sorted((tmp_path / "sink").glob("*.parquet"))] == mtimes

    ledger = engine.read_ledger(tmp_path / "runs" / "ledger.jsonl")
    assert [e["status"] for e in ledger] == ["success"]
    assert ledger[0]["key"] == "2026-12-22"


def test_new_key_runs_again(spark, tmp_path: Path):
    engine = _engine(spark, tmp_path)
    assert engine.run(_spec(tmp_path, key="2026-12-22")).status == "success"
    assert engine.run(_spec(tmp_path, key="2026-12-23")).status == "success"
    assert len(engine.read_ledger(tmp_path / "runs" / "ledger.jsonl")) == 2


def test_rerun_strategy_never_skips(spark, tmp_path: Path):
    engine = _engine(spark, tmp_path)
    assert engine.run(_spec(tmp_path, strategy="rerun")).status == "success"
    second = engine.run(_spec(tmp_path, strategy="rerun"))
    assert second.status == "success"
    assert second.idempotent_skip is False


def test_changed_config_invalidates_previous_success(spark, tmp_path: Path):
    engine = _engine(spark, tmp_path)
    first = engine.run(_spec(tmp_path))
    assert first.status == "success"

    changed = _spec(tmp_path)
    changed.transform[0].model_extra["condition"] = "status IN ('SUCCESS', 'FAILED')"
    second = engine.run(changed)
    assert second.status == "success"
    assert second.idempotent_skip is False
    assert second.spec_hash != first.spec_hash


def test_atomic_write_leaves_no_staging_dir(spark, tmp_path: Path):
    engine = _engine(spark, tmp_path)
    result = engine.run(_spec(tmp_path, atomic=True))
    assert result.status == "success"
    sink = tmp_path / "sink"
    assert sink.is_dir()
    assert not (tmp_path / ("sink" + ".__staging__")).exists()
    assert spark.read.parquet(str(sink)).count() == 2
