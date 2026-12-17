"""Spark execution engine: load sources, execute DAG, check quality, write sink."""

from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from .context import TransformContext
from .dag import ExecutionPlan, build_plan
from .errors import ConfigError, DataQualityError, ExecutionError, FrameworkError
from .quality import QualityReport, evaluate_quality
from .registry import TransformerRegistry, default_registry
from .spec import PipelineSpec, SinkSpec, SourceSpec


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _schema_to_list(schema: Any) -> list[dict[str, str]]:
    return [
        {
            "name": field.name,
            "type": field.dataType.simpleString(),
            "nullable": field.nullable,
        }
        for field in schema.fields
    ]


@dataclass
class SourceRunMetric:
    name: str
    type: str
    path: str
    duration_ms: int
    rows: int | None = None
    schema: list[dict[str, str]] | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "name": self.name,
            "type": self.type,
            "path": self.path,
            "duration_ms": self.duration_ms,
        }
        if self.rows is not None:
            data["rows"] = self.rows
        if self.schema is not None:
            data["schema"] = self.schema
        return data


@dataclass
class StepRunMetric:
    step_id: str
    transformer: str
    inputs: list[str]
    duration_ms: int
    cached: bool = False
    materialize_ms: int | None = None
    input_rows: dict[str, int] | None = None
    rows_out: int | None = None
    schema: list[dict[str, str]] | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "step_id": self.step_id,
            "transformer": self.transformer,
            "inputs": self.inputs,
            "duration_ms": self.duration_ms,
            "cached": self.cached,
        }
        if self.materialize_ms is not None:
            data["materialize_ms"] = self.materialize_ms
        if self.input_rows is not None:
            data["input_rows"] = self.input_rows
        if self.rows_out is not None:
            data["rows_out"] = self.rows_out
        if self.schema is not None:
            data["schema"] = self.schema
        return data


@dataclass
class RunResult:
    run_id: str
    job: str
    status: str
    started_at: str
    finished_at: str
    duration_ms: int
    output: str
    output_rows: int | None = None
    sink_path: str | None = None
    sources: list[SourceRunMetric] = field(default_factory=list)
    steps: list[StepRunMetric] = field(default_factory=list)
    quality: dict[str, Any] | None = None
    quarantine_path: str | None = None
    error: str | None = None
    lineage: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self, *, include_lineage: bool = True) -> dict[str, Any]:
        data: dict[str, Any] = {
            "run_id": self.run_id,
            "job": self.job,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_ms": self.duration_ms,
            "output": self.output,
            "output_rows": self.output_rows,
            "sink_path": self.sink_path,
            "sources": [source.to_dict() for source in self.sources],
            "steps": [step.to_dict() for step in self.steps],
            "quality": self.quality,
            "quarantine_path": self.quarantine_path,
        }
        if self.error:
            data["error"] = self.error
        if include_lineage:
            data["lineage"] = self.lineage
        return data


class PipelineEngine:
    """Executes declarative pipelines on Spark.

    The engine can accept an externally managed SparkSession (recommended in
    tests or when submitted with spark-submit); otherwise it creates one using
    ``spec.spark`` / ``STF_MASTER``.
    """

    def __init__(
        self,
        spark: SparkSession | None = None,
        registry: TransformerRegistry | None = None,
        runs_dir: str | Path | None = None,
        lineage_dir: str | Path | None = None,
        load_entry_points: bool = False,
    ) -> None:
        self._spark = spark
        self._owns_spark = False
        self.registry = registry or default_registry()
        if load_entry_points:
            self.registry.load_entry_points()
        self.runs_dir = Path(runs_dir) if runs_dir else (
            Path(os.environ["STF_RUNS_DIR"]) if os.environ.get("STF_RUNS_DIR") else None
        )
        self.lineage_dir = Path(lineage_dir) if lineage_dir else (
            Path(os.environ["STF_LINEAGE_DIR"]) if os.environ.get("STF_LINEAGE_DIR") else None
        )

    # ------------------------------------------------------------------
    # Spark session / config
    # ------------------------------------------------------------------
    @property
    def spark(self) -> SparkSession | None:
        return self._spark

    def _get_spark(self, spec: PipelineSpec) -> SparkSession:
        if self._spark is not None:
            return self._spark
        master = spec.spark.master or os.environ.get("STF_MASTER") or "local[*]"
        builder = SparkSession.builder.appName(spec.spark.app_name).master(master)
        if not os.environ.get("STF_SPARK_UI"):
            builder = builder.config("spark.ui.enabled", "false")
        self._spark = builder.getOrCreate()
        self._owns_spark = True
        return self._spark

    def _apply_spark_config(self, spark: SparkSession, spec: PipelineSpec) -> None:
        if spec.spark.shuffle_partitions is not None:
            spark.conf.set("spark.sql.shuffle.partitions", str(spec.spark.shuffle_partitions))
        for key, value in spec.spark.conf.items():
            spark.conf.set(key, value)
        try:
            spark.sparkContext.setLogLevel(spec.spark.log_level)
        except Exception:  # noqa: BLE001
            pass

    def shutdown(self) -> None:
        if self._owns_spark and self._spark is not None:
            self._spark.stop()
        self._spark = None
        self._owns_spark = False

    # ------------------------------------------------------------------
    # IO helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _stringify_options(options: dict[str, Any]) -> dict[str, str]:
        result: dict[str, str] = {}
        for key, value in options.items():
            if isinstance(value, bool):
                result[str(key)] = "true" if value else "false"
            else:
                result[str(key)] = str(value)
        return result

    def _read_source(self, spark: SparkSession, source: SourceSpec) -> DataFrame:
        options = self._stringify_options(source.options)
        if source.type == "csv":
            merged = {"header": "true", "inferSchema": "true"}
            merged.update(options)
            return spark.read.options(**merged).csv(source.path)
        if source.type == "parquet":
            return spark.read.options(**options).parquet(source.path)
        if source.type == "json":
            return spark.read.options(**options).json(source.path)
        raise ConfigError(f"unsupported source type: {source.type}")

    def _write_sink(self, spark: SparkSession, df: DataFrame, sink: SinkSpec) -> None:
        writer = df.write.options(**self._stringify_options(sink.options))
        mode = sink.mode
        previous_overwrite_mode: str | None = None
        if mode == "overwrite_partitions":
            try:
                previous_overwrite_mode = spark.conf.get("spark.sql.sources.partitionOverwriteMode")
            except Exception:  # noqa: BLE001
                previous_overwrite_mode = None
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
            writer = writer.mode("overwrite")
        else:
            writer = writer.mode(mode)
        if sink.partition_by:
            writer = writer.partitionBy(*sink.partition_by)
        try:
            writer.format(sink.type).save(sink.path)
        finally:
            if mode == "overwrite_partitions":
                if previous_overwrite_mode is not None:
                    spark.conf.set("spark.sql.sources.partitionOverwriteMode", previous_overwrite_mode)

    def _write_quarantine(self, df: DataFrame, spec: PipelineSpec) -> str | None:
        path = spec.quality.quarantine_path
        if not path or df is None:
            return None
        if spec.quality.quarantine_format == "csv":
            df.write.mode("overwrite").option("header", "true").csv(path)
        else:
            df.write.mode("overwrite").parquet(path)
        return path

    # ------------------------------------------------------------------
    # Persistence of run records / lineage
    # ------------------------------------------------------------------
    def _persist(self, result: RunResult) -> None:
        if self.runs_dir:
            self.runs_dir.mkdir(parents=True, exist_ok=True)
            (self.runs_dir / f"{result.run_id}.json").write_text(
                json.dumps(result.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
            )
        if self.lineage_dir and result.lineage:
            self.lineage_dir.mkdir(parents=True, exist_ok=True)
            target = self.lineage_dir / f"{result.run_id}.jsonl"
            with target.open("w", encoding="utf-8") as handle:
                for event in result.lineage:
                    handle.write(json.dumps(event, ensure_ascii=False) + "\n")

    # ------------------------------------------------------------------
    # Run
    # ------------------------------------------------------------------
    def validate(self, spec: PipelineSpec) -> ExecutionPlan:
        return build_plan(spec, self.registry)

    def run(self, spec: PipelineSpec) -> RunResult:
        started_at = _now_iso()
        start_time = time.perf_counter()
        run_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + uuid.uuid4().hex[:8]
        plan = self.validate(spec)
        collect_stats = spec.spark.collect_step_stats

        source_metrics: list[SourceRunMetric] = []
        node_rows: dict[str, int] = {}
        step_metrics: list[StepRunMetric] = []
        lineage: list[dict[str, Any]] = []
        cached_dfs: list[DataFrame] = []
        result = RunResult(
            run_id=run_id,
            job=spec.job,
            status="running",
            started_at=started_at,
            finished_at="",
            duration_ms=0,
            output=plan.output,
        )
        sink_started = 0.0
        try:
            spark = self._get_spark(spec)
            self._apply_spark_config(spark, spec)

            dataframes: dict[str, DataFrame] = {}
            for name, source in plan.sources.items():
                t0 = time.perf_counter()
                try:
                    dataframes[name] = self._read_source(spark, source)
                except Exception as exc:  # noqa: BLE001
                    raise ExecutionError(f"failed to load source {name!r} ({source.path}): {exc}") from exc
                duration_ms = int((time.perf_counter() - t0) * 1000)
                rows: int | None = None
                schema: list[dict[str, str]] | None = None
                if collect_stats:
                    rows = int(dataframes[name].count())
                    schema = _schema_to_list(dataframes[name].schema)
                    node_rows[name] = rows
                    source_metrics.append(
                        SourceRunMetric(
                            name=name,
                            type=source.type,
                            path=source.path,
                            duration_ms=duration_ms,
                            rows=rows,
                            schema=schema,
                        )
                    )
                event: dict[str, Any] = {
                    "ts": _now_iso(),
                    "run_id": run_id,
                    "job": spec.job,
                    "event": "source_loaded",
                    "source": name,
                    "type": source.type,
                    "path": source.path,
                    "duration_ms": duration_ms,
                }
                if rows is not None:
                    event["rows"] = rows
                lineage.append(event)

            for planned in plan.steps:
                step = planned.step
                inputs = {name: dataframes[name] for name in planned.inputs}
                input_rows = (
                    {name: node_rows[name] for name in planned.inputs if name in node_rows}
                    if collect_stats
                    else None
                )
                ctx = TransformContext(job=spec.job, step_id=step.id, run_id=run_id, spark=spark)
                t0 = time.perf_counter()
                try:
                    output_df = planned.transformer.transform(inputs, planned.params, ctx)
                except ConfigError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    raise ExecutionError(
                        f"step {step.id!r} ({step.type}) failed: {type(exc).__name__}: {exc}"
                    ) from exc
                if not isinstance(output_df, DataFrame):
                    raise ExecutionError(
                        f"step {step.id!r} ({step.type}) returned {type(output_df).__name__}, expected DataFrame"
                    )
                if step.cache or collect_stats:
                    output_df = output_df.cache()
                    cached_dfs.append(output_df)
                duration_ms = int((time.perf_counter() - t0) * 1000)
                materialize_ms: int | None = None
                rows_out: int | None = None
                schema_out: list[dict[str, str]] | None = None
                if collect_stats:
                    m0 = time.perf_counter()
                    rows_out = int(output_df.count())
                    materialize_ms = int((time.perf_counter() - m0) * 1000)
                    schema_out = _schema_to_list(output_df.schema)
                    node_rows[step.id] = rows_out
                dataframes[step.id] = output_df
                step_metrics.append(
                    StepRunMetric(
                        step_id=step.id,
                        transformer=step.type,
                        inputs=planned.inputs,
                        duration_ms=duration_ms,
                        cached=step.cache,
                        materialize_ms=materialize_ms,
                        input_rows=input_rows,
                        rows_out=rows_out,
                        schema=schema_out,
                    )
                )
                step_event: dict[str, Any] = {
                    "ts": _now_iso(),
                    "run_id": run_id,
                    "job": spec.job,
                    "event": "step_completed",
                    "step_id": step.id,
                    "transformer": step.type,
                    "inputs": planned.inputs,
                    "output": step.id,
                    "duration_ms": duration_ms,
                }
                if rows_out is not None:
                    step_event["rows_out"] = rows_out
                if materialize_ms is not None:
                    step_event["materialize_ms"] = materialize_ms
                lineage.append(step_event)

            final_df = dataframes[plan.output]
            result.sources = source_metrics
            result.steps = step_metrics
            result.lineage = lineage

            # Data quality: isolate bad rows, persist quarantine and block the
            # sink when error-level rules fail (configurable per pipeline).
            report: QualityReport | None = None
            if spec.quality.rules:
                q_start = time.perf_counter()
                report = evaluate_quality(final_df, spec.quality)
                q_duration = int((time.perf_counter() - q_start) * 1000)
                result.quality = report.to_dict()
                lineage.append(
                    {
                        "ts": _now_iso(),
                        "run_id": run_id,
                        "job": spec.job,
                        "event": "quality_checked",
                        "duration_ms": q_duration,
                        "metrics": report.to_dict(),
                    }
                )
                if report.quarantine_df is not None and spec.quality.quarantine_path:
                    result.quarantine_path = self._write_quarantine(report.quarantine_df, spec)
                    lineage.append(
                        {
                            "ts": _now_iso(),
                            "run_id": run_id,
                            "job": spec.job,
                            "event": "quarantine_written",
                            "path": result.quarantine_path,
                            "rows": report.quarantined_rows,
                        }
                    )
                if report.has_errors and spec.quality.fail_on_error:
                    raise DataQualityError(
                        f"data quality checks failed: {report.quarantined_rows} row(s) quarantined",
                        metrics=report.to_dict(),
                    )
                clean_df = report.clean_df
                result.output_rows = report.clean_rows if spec.spark.count_output_rows else None
            else:
                clean_df = final_df
                result.output_rows = final_df.count() if spec.spark.count_output_rows else None

            sink_t0 = time.perf_counter()
            self._write_sink(spark, clean_df, spec.sink)
            sink_duration_ms = int((time.perf_counter() - sink_t0) * 1000)
            result.sink_path = spec.sink.path
            lineage.append(
                {
                    "ts": _now_iso(),
                    "run_id": run_id,
                    "job": spec.job,
                    "event": "sink_written",
                    "path": spec.sink.path,
                    "type": spec.sink.type,
                    "mode": spec.sink.mode,
                    "rows": result.output_rows,
                    "duration_ms": sink_duration_ms,
                }
            )

            result.status = "success"
            result.finished_at = _now_iso()
            result.duration_ms = int((time.perf_counter() - start_time) * 1000)
            self._persist(result)
            return result
        except DataQualityError as exc:
            result.status = "failed"
            result.error = str(exc)
            if exc.metrics:
                result.quality = exc.metrics
            result.finished_at = _now_iso()
            result.duration_ms = int((time.perf_counter() - start_time) * 1000)
            result.sources = source_metrics
            result.steps = step_metrics
            result.lineage = lineage
            self._persist(result)
            raise
        except FrameworkError as exc:
            result.status = "failed"
            result.error = str(exc)
            result.finished_at = _now_iso()
            result.duration_ms = int((time.perf_counter() - start_time) * 1000)
            result.sources = source_metrics
            result.steps = step_metrics
            result.lineage = lineage
            self._persist(result)
            raise
        except Exception as exc:  # noqa: BLE001
            result.status = "failed"
            result.error = f"{type(exc).__name__}: {exc}"
            result.finished_at = _now_iso()
            result.duration_ms = int((time.perf_counter() - start_time) * 1000)
            result.sources = source_metrics
            result.steps = step_metrics
            result.lineage = lineage
            self._persist(result)
            raise ExecutionError(result.error) from exc
        finally:
            for df in cached_dfs:
                try:
                    df.unpersist()
                except Exception:  # noqa: BLE001
                    pass