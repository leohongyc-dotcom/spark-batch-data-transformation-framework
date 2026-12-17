from __future__ import annotations

from pathlib import Path

import pytest

from spark_transform_framework.config import load_pipeline, parse_pipeline
from spark_transform_framework.errors import ConfigError

ROOT = Path(__file__).resolve().parents[1]


def test_load_bank_demo_config() -> None:
    spec = load_pipeline(ROOT / "configs" / "bank_txn_summary.yaml")
    assert spec.job == "bank_txn_summary"
    assert set(spec.resolved_sources()) == {"txn", "merchants"}
    assert spec.transform[3].type == "join"
    assert spec.transform[3].params["broadcast"] is True
    assert spec.sink.path.endswith("data/processed/txn_summary") or "txn_summary" in spec.sink.path
    assert spec.quality.rules[0].type == "not_null"


def test_env_expansion_and_relative_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STF_DATA_DIR", str(tmp_path / "in"))
    config = tmp_path / "pipeline.yaml"
    config.write_text(
        """
job: env_demo
source: { type: csv, path: "${STF_DATA_DIR}/a.csv" }
sink: { type: parquet, path: "${STF_OUT_DIR:-out}" }
""",
        encoding="utf-8",
    )
    spec = load_pipeline(config)
    assert spec.source is not None
    assert spec.source.path == str((tmp_path / "in" / "a.csv").resolve())
    assert spec.sink.path == str((tmp_path / "out").resolve())


def test_quality_shorthand_list() -> None:
    spec = parse_pipeline(
        {
            "job": "q",
            "source": {"type": "csv", "path": "/tmp/a.csv"},
            "sink": {"type": "parquet", "path": "/tmp/out"},
            "quality": [{"type": "not_null", "columns": ["id"]}],
        }
    )
    assert len(spec.quality.rules) == 1


def test_duplicate_step_ids_rejected() -> None:
    with pytest.raises(ConfigError, match="duplicate step id"):
        parse_pipeline(
            {
                "job": "bad",
                "source": {"type": "csv", "path": "/tmp/a.csv"},
                "transform": [
                    {"id": "a", "type": "filter", "condition": "id > 1"},
                    {"id": "a", "type": "filter", "condition": "id > 2"},
                ],
                "sink": {"type": "parquet", "path": "/tmp/out"},
            }
        )


def test_missing_source_rejected() -> None:
    with pytest.raises(ConfigError, match="at least one source"):
        parse_pipeline({"job": "bad", "sink": {"type": "parquet", "path": "/tmp/out"}})