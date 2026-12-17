"""Run the bundled synthetic bank pipeline through the framework engine."""

from __future__ import annotations

import json
from pathlib import Path

from spark_transform_framework.config import load_pipeline
from spark_transform_framework.engine import PipelineEngine

ROOT = Path(__file__).resolve().parents[1]


def main() -> int:
    spec = load_pipeline(ROOT / "configs" / "bank_txn_summary.yaml")
    engine = PipelineEngine(
        runs_dir=ROOT / "data" / "runs",
        lineage_dir=ROOT / "data" / "lineage",
    )
    try:
        result = engine.run(spec)
    finally:
        engine.shutdown()
    print(
        json.dumps(
            {
                "run_id": result.run_id,
                "status": result.status,
                "output_rows": result.output_rows,
                "duration_ms": result.duration_ms,
                "sink_path": result.sink_path,
                "quality": result.quality,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())