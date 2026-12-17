"""Export the bank demo data story, including a quality-failure scenario.

Example:
    python examples/export_demo_story.py --output story.json
"""

from __future__ import annotations

import argparse
import json
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession

from spark_transform_framework.config import load_pipeline
from spark_transform_framework.story import build_story_from_spec

ROOT = Path(__file__).resolve().parents[1]


def _append_dirty_rows(source_csv: Path, target_csv: Path) -> int:
    text = source_csv.read_text(encoding="utf-8")
    if not text.endswith("\n"):
        text += "\n"
    injected = [
        "T90000001,A009001,C009001,B001,M9998,P001,250.00,2026-12-17 10:00:00,2026-12-17,SUCCESS",
        "T90000002,A009002,C009002,B002,M9999,P002,500.00,2026-12-17 10:00:01,2026-12-17,SUCCESS",
    ]
    target_csv.write_text(text + "\n".join(injected) + "\n", encoding="utf-8")
    return len(injected)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="story.json", help="Where to write the combined story JSON")
    parser.add_argument(
        "--benchmark",
        default=str(ROOT / "benchmark" / "results" / "benchmark.json"),
        help="Benchmark JSON to embed (skipped if missing)",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder.master("local[4]")
        .appName("stf-export-demo-story")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        config_path = ROOT / "configs" / "bank_txn_summary.yaml"
        normal_spec = load_pipeline(config_path)
        story = build_story_from_spec(
            normal_spec,
            spark=spark,
            benchmark_path=args.benchmark,
            sample_rows=3,
            top_values=8,
            commit=_read_commit(),
        )

        with tempfile.TemporaryDirectory(prefix="stf-dirty-demo-") as tmp:
            tmp_path = Path(tmp)
            dirty_csv = tmp_path / "dwd_txn_dirty.csv"
            injected_count = _append_dirty_rows(
                ROOT / "data" / "bank_demo" / "dwd_txn.csv", dirty_csv
            )
            dirty_spec = normal_spec.model_copy(deep=True)
            dirty_spec.sources["txn"].path = str(dirty_csv)
            dirty_spec.sink.path = str(tmp_path / "processed" / "txn_summary")
            dirty_spec.quality.quarantine_path = str(
                tmp_path / "processed" / "txn_summary_quarantine"
            )
            dirty_story = build_story_from_spec(
                dirty_spec,
                spark=spark,
                sample_rows=0,
                top_values=5,
            )
            failure = dirty_story.get("failure") or {}
            story["quality_failure"] = {
                "title": "异常数据演练：未知商户触发质量拦截",
                "description": (
                    f"在原合成交易数据中注入 {injected_count} 条未知商户交易（M9998、M9999）。"
                    "左连接商户维表后 merchant_name 为空，required_columns 规则拦截，"
                    "2 行进入隔离区，sink 写入被阻断。"
                ),
                "injected_rows": injected_count,
                "status": dirty_story["run"].get("status"),
                "error": failure.get("error"),
                "quality": dirty_story.get("quality"),
                "quarantine_rows": failure.get("quarantine_rows"),
                "quarantine_samples": failure.get("quarantine_samples") or [],
                "sink_blocked": failure.get("sink_blocked", False),
                "run_id": dirty_story["run"].get("run_id"),
                "trace": dirty_story.get("trace") or [],
            }
    finally:
        spark.stop()

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(story, ensure_ascii=False, indent=2), encoding="utf-8")
    print(
        f"OK story={output} sources={len(story.get('sources') or [])} "
        f"trace={len(story.get('trace') or [])} "
        f"quarantined={(story.get('quality_failure') or {}).get('quarantine_rows')}"
    )
    return 0


def _read_commit() -> str | None:
    import subprocess

    try:
        output = subprocess.check_output(
            ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
        return output.decode("utf-8", errors="replace").strip() or None
    except Exception:  # noqa: BLE001
        return None


if __name__ == "__main__":
    raise SystemExit(main())