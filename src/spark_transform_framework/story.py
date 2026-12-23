"""Build a JSON "data story" artifact from a real Spark run.

The story intentionally separates three questions:

1. What is the input data like?        -> source profiles (`profile.py`)
2. What did the framework change?      -> per-step rows / schemas / params
3. What was the final result & quality -> output profile + quality report

It also embeds benchmark results when available. Everything is computed from
one actual run and written as a static JSON artifact, so the public portfolio
page can render interactive charts without exposing a Spark endpoint.
"""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from .config import load_pipeline
from .engine import PipelineEngine
from .errors import DataQualityError, ExecutionError, FrameworkError
from .profile import profile_dataframe, rows_to_records
from .spec import PipelineSpec, StepSpec

_REPO_URL = "https://github.com/leohongyc-dotcom/spark-batch-data-transformation-framework"

_TRANSFORMER_LABELS = {
    "filter": "过滤",
    "select": "字段选择",
    "cast": "类型转换",
    "rename": "字段重命名",
    "drop_columns": "删除字段",
    "with_column": "派生字段",
    "deduplicate": "去重",
    "join": "关联",
    "aggregate": "分组聚合",
    "repartition": "重分区",
    "limit": "截断",
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _public_path(raw: str | None) -> str | None:
    """Convert local/absolute data paths into a repo-style relative label.

    Story JSON is published to a public web page; avoid leaking Windows user
    names or drive letters from build machines.
    """
    if not raw:
        return None
    parts = [part for part in str(raw).replace("\\", "/").split("/") if part and not part.endswith(":")]
    for marker in ("data", "configs", "frontend", "examples", "tests"):
        if marker in parts:
            return "/".join(parts[parts.index(marker):])
    return "/".join(parts[-2:]) if len(parts) >= 2 else (parts[0] if parts else "")


def _git_commit(config_path: str | Path | None) -> str | None:
    cwd = Path(config_path).resolve().parent if config_path else Path.cwd()
    try:
        output = subprocess.check_output(
            ["git", "-C", str(cwd), "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
        return output.decode("utf-8", errors="replace").strip() or None
    except Exception:  # noqa: BLE001
        return None


def _read_path(spark: SparkSession, path: Path, file_type: str) -> DataFrame:
    raw = str(path)
    if file_type == "parquet":
        return spark.read.parquet(raw)
    if file_type == "csv":
        return spark.read.option("header", "true").option("inferSchema", "true").csv(raw)
    if file_type == "json":
        return spark.read.json(raw)
    raise ExecutionError(f"unsupported file type for story export: {file_type}")


def _schema_changes(
    input_schemas: dict[str, list[dict[str, Any]]],
    output_schema: list[dict[str, Any]] | None,
) -> dict[str, Any]:
    # Compare against the primary (first/left) input so a join clearly shows
    # the dimension columns it brings in; single-input steps compare directly.
    primary: dict[str, str] = {}
    if input_schemas:
        first_schema = next(iter(input_schemas.values()), None) or []
        primary = {item["name"]: item.get("type", "") for item in first_schema}
    out_by_name = {item["name"]: item.get("type", "") for item in (output_schema or [])}
    added = [name for name in out_by_name if name not in primary]
    removed = [name for name in primary if name not in out_by_name]
    type_changed = [
        {"name": name, "before": before, "after": out_by_name[name]}
        for name, before in primary.items()
        if name in out_by_name and out_by_name[name] != before
    ]
    return {"added": added, "removed": removed, "type_changed": type_changed}


def _summarize_benchmark(path: str | Path | None) -> dict[str, Any] | None:
    if not path:
        return None
    target = Path(path)
    if not target.exists():
        return None
    payload = json.loads(target.read_text(encoding="utf-8"))
    groups: dict[str, Any] = {}
    for group_name, group in (payload.get("groups") or {}).items():
        experiments = []
        for item in group.get("experiments") or []:
            experiments.append(
                {
                    key: item.get(key)
                    for key in (
                        "name",
                        "label",
                        "description",
                        "iterations",
                        "runtime_ms_median",
                        "runtime_ms_min",
                        "runtime_ms_max",
                        "speedup_vs_baseline",
                        "shuffle_read_bytes_median",
                        "shuffle_write_bytes_median",
                        "spill_bytes_median",
                        "tasks_median",
                    )
                    if key in item
                }
            )
        groups[group_name] = {"experiments": experiments}
    return {
        "generated_at": payload.get("generated_at"),
        "environment": payload.get("environment"),
        "dataset": payload.get("dataset"),
        "groups": groups,
    }


def _build_trace(
    spec: PipelineSpec,
    run_data: dict[str, Any],
    source_profiles: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    steps_by_id: dict[str, StepSpec] = {step.id: step for step in spec.transform}
    schema_map: dict[str, list[dict[str, Any]]] = {
        profile["name"]: profile.get("schema") or [] for profile in source_profiles
    }
    trace: list[dict[str, Any]] = []
    for step_data in run_data.get("steps") or []:
        step_id = step_data["step_id"]
        config_step = steps_by_id.get(step_id)
        inputs = list(step_data.get("inputs") or [])
        input_schemas = {name: schema_map.get(name, []) for name in inputs}
        output_schema = step_data.get("schema")
        schema_changes = _schema_changes(input_schemas, output_schema)
        input_rows = step_data.get("input_rows") or {}
        rows_out = step_data.get("rows_out")
        dropped_rows = None
        if len(inputs) == 1 and rows_out is not None and inputs[0] in input_rows:
            dropped_rows = input_rows[inputs[0]] - rows_out
        trace.append(
            {
                "step_id": step_id,
                "transformer": step_data.get("transformer"),
                "label": _TRANSFORMER_LABELS.get(step_data.get("transformer") or "", step_data.get("transformer")),
                "description": config_step.description if config_step else None,
                "inputs": inputs,
                "input_rows": input_rows,
                "rows_out": rows_out,
                "dropped_rows": dropped_rows,
                "duration_ms": step_data.get("duration_ms"),
                "materialize_ms": step_data.get("materialize_ms"),
                "cached": step_data.get("cached", False),
                "params": config_step.params if config_step else {},
                "schema_changes": schema_changes,
                "schema_out": output_schema or [],
            }
        )
        schema_map[step_id] = output_schema or []
    return trace


def _timings_from_lineage(lineage: list[dict[str, Any]]) -> list[dict[str, Any]]:
    timings: list[dict[str, Any]] = []
    for event in lineage:
        name = event.get("event")
        if name == "source_loaded":
            timings.append(
                {
                    "event": "source_loaded",
                    "label": f"读取源 {event.get('source')}",
                    "duration_ms": event.get("duration_ms"),
                    "rows": event.get("rows"),
                }
            )
        elif name == "quality_checked":
            timings.append(
                {
                    "event": "quality_checked",
                    "label": "数据质量校验",
                    "duration_ms": event.get("duration_ms"),
                }
            )
        elif name == "sink_written":
            timings.append(
                {
                    "event": "sink_written",
                    "label": "写入 Sink",
                    "duration_ms": event.get("duration_ms"),
                    "rows": event.get("rows"),
                }
            )
    return timings


def build_story_from_spec(
    spec: PipelineSpec,
    *,
    spark: SparkSession | None = None,
    benchmark_path: str | Path | None = None,
    sample_rows: int = 3,
    top_values: int = 8,
    commit: str | None = None,
) -> dict[str, Any]:
    """Run a pipeline and return the complete data-story dictionary.

    ``spec`` is copied before enabling step stats. A failed data-quality run
    still returns a story (with ``failure`` populated) so the caller can show
    quarantine evidence; non-quality framework errors are re-raised.
    """
    work_spec = spec.model_copy(deep=True)
    work_spec.spark.collect_step_stats = True

    tmp_runs = tempfile.TemporaryDirectory(prefix="stf-story-runs-")
    engine = PipelineEngine(spark=spark)
    engine.runs_dir = Path(tmp_runs.name)
    run_data: dict[str, Any] | None = None
    failure_message: str | None = None
    quarantine_samples: list[dict[str, Any]] = []
    source_profiles: list[dict[str, Any]] = []
    output_profile: dict[str, Any] | None = None
    environment: dict[str, Any] = {}
    failure_info: dict[str, Any] | None = None

    try:
        try:
            result = engine.run(work_spec)
            run_data = result.to_dict(include_lineage=True)
        except DataQualityError as exc:
            failure_message = str(exc)
            candidates = sorted(
                Path(tmp_runs.name).glob("*.json"),
                key=lambda item: item.stat().st_mtime,
            )
            if candidates:
                run_data = json.loads(candidates[-1].read_text(encoding="utf-8"))
            else:
                run_data = {
                    "status": "failed",
                    "error": failure_message,
                    "quality": exc.metrics,
                    "steps": [],
                    "sources": [],
                    "lineage": [],
                }

        active_spark = engine.spark
        if active_spark is None:
            raise ExecutionError("Spark session is unavailable after pipeline run")
        environment = {
            "spark_version": active_spark.version,
            "python": sys.version.split()[0],
            "master": work_spec.spark.master,
            "shuffle_partitions": work_spec.spark.shuffle_partitions,
        }

        quality = run_data.get("quality") or {}
        quarantine_rows = int(quality.get("quarantined_rows") or 0)
        if quarantine_rows > 0 and work_spec.quality.quarantine_path:
            quarantine_path = Path(work_spec.quality.quarantine_path)
            if quarantine_path.exists():
                try:
                    qdf = _read_path(active_spark, quarantine_path, work_spec.quality.quarantine_format)
                    quarantine_samples = rows_to_records(qdf, 5)
                except Exception:  # noqa: BLE001
                    quarantine_samples = []

        for name, source in work_spec.resolved_sources().items():
            df = engine._read_source(active_spark, source)
            profile = profile_dataframe(
                df,
                name=name,
                max_top_values=top_values,
                sample_rows=sample_rows,
            )
            profile["type"] = source.type
            profile["path"] = _public_path(source.path)
            source_profiles.append(profile)

        if run_data.get("status") == "success":
            sink = work_spec.sink
            sink_path = Path(sink.path)
            if sink_path.exists():
                out_df = _read_path(active_spark, sink_path, sink.type)
                output_profile = profile_dataframe(
                    out_df,
                    name="output",
                    max_top_values=top_values,
                    sample_rows=sample_rows,
                )
                output_profile["type"] = sink.type
                output_profile["path"] = _public_path(sink.path)

        if failure_message or run_data.get("status") == "failed":
            failure_info = {
                "error": run_data.get("error") or failure_message,
                "quarantine_rows": quarantine_rows,
                "quarantine_samples": quarantine_samples,
                "sink_blocked": run_data.get("sink_path") is None,
            }
    finally:
        try:
            engine.shutdown()
        finally:
            tmp_runs.cleanup()

    assert run_data is not None
    trace = _build_trace(work_spec, run_data, source_profiles)
    lineage = run_data.get("lineage") or []
    story: dict[str, Any] = {
        "schema_version": "1.0",
        "generated_at": _now_iso(),
        "project": {
            "name": "Spark 批数据处理转换框架",
            "repository": _REPO_URL,
            "commit": commit,
        },
        "job": work_spec.job,
        "description": work_spec.description,
        "environment": environment,
        "run": {
            "run_id": run_data.get("run_id"),
            "status": run_data.get("status"),
            "started_at": run_data.get("started_at"),
            "finished_at": run_data.get("finished_at"),
            "duration_ms": run_data.get("duration_ms"),
            "output": run_data.get("output"),
            "output_rows": run_data.get("output_rows"),
            "sink": {
                "type": work_spec.sink.type,
                "path": _public_path(work_spec.sink.path),
                "mode": work_spec.sink.mode,
            },
            "quarantine_path": _public_path(run_data.get("quarantine_path"))
            if run_data.get("quarantine_path")
            else None,
        },
        "sources": source_profiles,
        "trace": trace,
        "timings": _timings_from_lineage(lineage),
        "quality": run_data.get("quality"),
        "output": output_profile,
        "failure": failure_info,
        "benchmark": _summarize_benchmark(benchmark_path),
    }
    return story


def export_story(
    config_path: str | Path,
    output_path: str | Path,
    *,
    benchmark_path: str | Path | None = None,
    sample_rows: int = 3,
    top_values: int = 8,
) -> dict[str, Any]:
    """Execute a config, build its data story and write it as pretty JSON."""
    spec = load_pipeline(config_path)
    story = build_story_from_spec(
        spec,
        benchmark_path=benchmark_path,
        sample_rows=sample_rows,
        top_values=top_values,
        commit=_git_commit(config_path),
    )
    target = Path(output_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(story, ensure_ascii=False, indent=2), encoding="utf-8")
    return story