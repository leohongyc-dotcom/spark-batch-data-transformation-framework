"""Spark execution engine: load sources, execute DAG, check quality, write sink."""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from pyspark.sql import DataFrame, SparkSession

from .context import TransformContext
from .dag import ExecutionPlan, build_plan
from .errors import ConfigError, DataQualityError, ExecutionError, FrameworkError
from .lineage import build_run_events
from .quality import QualityReport, evaluate_quality
from .registry import TransformerRegistry, default_registry
from .spec import PipelineSpec, SinkSpec, SourceSpec

STAGING_SUFFIX = ".__staging__"


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def _spec_hash(spec: PipelineSpec) -> str:
    """Stable fingerprint of the pipeline definition, used for重跑判定."""
    payload = json.dumps(
        spec.model_dump(mode="json"), ensure_ascii=False, sort_keys=True, default=str
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _is_local_path(path: str) -> bool:
    return "://" not in path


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
    spec_hash: str | None = None
    idempotent_skip: bool = False
    previous_run_id: str | None = None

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
            "spec_hash": self.spec_hash,
            "idempotent_skip": self.idempotent_skip,
        }
        if self.previous_run_id:
            data["previous_run_id"] = self.previous_run_id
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
        event_hook: Callable[[dict[str, Any]], None] | None = None,
    ) -> None:
        self._spark = spark
        self._owns_spark = False
        self._event_hook = event_hook
        self._current_run_id: str | None = None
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
    # Execution events (observability hook)
    # ------------------------------------------------------------------
    def _emit(self, event_type: str, **payload: Any) -> None:
        """Push an execution event to the optional observer hook.

        The hook is a plain callable (queue, websocket, metrics client...).
        Observer failures are swallowed: monitoring must never break a run.
        """
        if self._event_hook is None:
            return
        try:
            self._event_hook(
                {
                    "type": event_type,
                    "ts": _now_iso(),
                    "run_id": self._current_run_id,
                    **payload,
                }
            )
        except Exception:  # noqa: BLE001
            pass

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
        mode = sink.mode
        # 原子落盘：先写 staging，再整体替换正式目录。只有 overwrite + 本地路径才成立，
        # 其他情况直接写，避免给出一个"看起来原子其实不是"的保证。
        atomic = sink.atomic_write and mode == "overwrite" and _is_local_path(sink.path)
        target = sink.path + STAGING_SUFFIX if atomic else sink.path
        if atomic:
            staging = Path(target)
            if staging.exists():
                shutil.rmtree(staging, ignore_errors=True)

        writer = df.write.options(**self._stringify_options(sink.options))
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
            writer.format(sink.type).save(target)
        finally:
            if mode == "overwrite_partitions":
                if previous_overwrite_mode is not None:
                    spark.conf.set("spark.sql.sources.partitionOverwriteMode", previous_overwrite_mode)

        if atomic:
            final = Path(sink.path)
            if final.exists():
                shutil.rmtree(final, ignore_errors=True)
            shutil.move(target, sink.path)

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
    def _persist(self, result: RunResult, spec: PipelineSpec | None = None) -> None:
        if self.runs_dir:
            self.runs_dir.mkdir(parents=True, exist_ok=True)
            (self.runs_dir / f"{result.run_id}.json").write_text(
                json.dumps(result.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8"
            )
        if not self.lineage_dir:
            return
        formats = spec.lineage.format if spec is not None else "internal"
        self.lineage_dir.mkdir(parents=True, exist_ok=True)
        if result.lineage and formats in {"internal", "both"}:
            target = self.lineage_dir / f"{result.run_id}.jsonl"
            with target.open("w", encoding="utf-8") as handle:
                for event in result.lineage:
                    handle.write(json.dumps(event, ensure_ascii=False) + "\n")
        if spec is not None and formats in {"openlineage", "both"} and not result.idempotent_skip:
            # 幂等跳过没有产生新数据，不对外发 OpenLineage 事件，避免平台误以为表被刷新。
            events = build_run_events(spec, result, namespace=spec.lineage.namespace)
            ol_target = self.lineage_dir / f"{result.run_id}.openlineage.jsonl"
            with ol_target.open("w", encoding="utf-8") as handle:
                for event in events:
                    handle.write(json.dumps(event, ensure_ascii=False) + "\n")

    # ------------------------------------------------------------------
    # Idempotency ledger
    # ------------------------------------------------------------------
    def _ledger_path(self, spec: PipelineSpec) -> Path | None:
        if spec.idempotency is None:
            return None
        if spec.idempotency.ledger_path:
            return Path(spec.idempotency.ledger_path)
        if self.runs_dir:
            return self.runs_dir / "ledger.jsonl"
        return Path("data") / "ledger.jsonl"

    @staticmethod
    def read_ledger(path: str | Path) -> list[dict[str, Any]]:
        target = Path(path)
        if not target.exists():
            return []
        entries: list[dict[str, Any]] = []
        for line in target.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return entries

    def _find_successful_run(self, spec: PipelineSpec, spec_hash: str) -> dict[str, Any] | None:
        assert spec.idempotency is not None
        path = self._ledger_path(spec)
        if path is None:
            return None
        for entry in reversed(self.read_ledger(path)):
            if (
                entry.get("job") == spec.job
                and entry.get("key") == spec.idempotency.key
                and entry.get("status") == "success"
                and entry.get("spec_hash") == spec_hash
            ):
                return entry
        return None

    def _append_ledger(self, spec: PipelineSpec, result: RunResult) -> None:
        if spec.idempotency is None:
            return
        path = self._ledger_path(spec)
        if path is None:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        entry = {
            "ts": result.finished_at or _now_iso(),
            "job": spec.job,
            "key": spec.idempotency.key,
            "spec_hash": result.spec_hash,
            "run_id": result.run_id,
            "status": result.status,
            "output_rows": result.output_rows,
            "sink_path": result.sink_path,
        }
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, ensure_ascii=False) + "\n")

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
        spec_hash = _spec_hash(spec)
        self._current_run_id = run_id
        self._emit(
            "run_start",
            job=spec.job,
            sources=list(plan.sources),
            steps=[step.step.id for step in plan.steps],
            output=plan.output,
        )

        # 幂等：同一 job + 同一幂等键 + 同一份配置已经成功过，就直接跳过，不启动 Spark、
        # 不碰 sink。这样调度系统的重试语义是"重试同一批次"而不是"再追加一遍数据"。
        if spec.idempotency is not None and spec.idempotency.strategy == "skip":
            previous = self._find_successful_run(spec, spec_hash)
            if previous is not None:
                skipped = RunResult(
                    run_id=run_id,
                    job=spec.job,
                    status="skipped",
                    started_at=started_at,
                    finished_at=_now_iso(),
                    duration_ms=int((time.perf_counter() - start_time) * 1000),
                    output=plan.output,
                    output_rows=previous.get("output_rows"),
                    sink_path=previous.get("sink_path"),
                    spec_hash=spec_hash,
                    idempotent_skip=True,
                    previous_run_id=previous.get("run_id"),
                )
                self._persist(skipped, spec)
                self._emit(
                    "run_skipped",
                    job=spec.job,
                    key=spec.idempotency.key,
                    previous_run_id=previous.get("run_id"),
                    output_rows=previous.get("output_rows"),
                )
                return skipped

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
            spec_hash=spec_hash,
        )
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
                self._emit(
                    "source_loaded",
                    source=name,
                    path=source.path,
                    rows=rows,
                    duration_ms=duration_ms,
                    schema=schema,
                )

            for planned in plan.steps:
                step = planned.step
                inputs = {name: dataframes[name] for name in planned.inputs}
                input_rows = (
                    {name: node_rows[name] for name in planned.inputs if name in node_rows}
                    if collect_stats
                    else None
                )
                ctx = TransformContext(job=spec.job, step_id=step.id, run_id=run_id, spark=spark)
                self._emit("step_start", step_id=step.id, transformer=step.type, inputs=planned.inputs)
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
                self._emit(
                    "step_completed",
                    step_id=step.id,
                    transformer=step.type,
                    inputs=planned.inputs,
                    rows_out=rows_out,
                    duration_ms=duration_ms,
                    materialize_ms=materialize_ms,
                    schema=schema_out,
                )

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
                self._emit("quality_checked", metrics=report.to_dict())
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
                    self._emit(
                        "quarantine_written",
                        path=result.quarantine_path,
                        rows=report.quarantined_rows,
                    )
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
            self._emit(
                "sink_written",
                path=spec.sink.path,
                sink_type=spec.sink.type,
                mode=spec.sink.mode,
                rows=result.output_rows,
                duration_ms=sink_duration_ms,
            )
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
            self._persist(result, spec)
            self._append_ledger(spec, result)
            self._emit(
                "run_finished",
                status="success",
                duration_ms=result.duration_ms,
                output_rows=result.output_rows,
                sink_path=result.sink_path,
            )
            return result
        except DataQualityError as exc:
            result.status = "failed"
            result.error = str(exc)
            if exc.metrics:
                result.quality = exc.metrics
            self._emit("run_failed", status="failed", error=result.error)
            result.finished_at = _now_iso()
            result.duration_ms = int((time.perf_counter() - start_time) * 1000)
            result.sources = source_metrics
            result.steps = step_metrics
            result.lineage = lineage
            self._persist(result, spec)
            self._append_ledger(spec, result)
            raise
        except FrameworkError as exc:
            result.status = "failed"
            result.error = str(exc)
            self._emit("run_failed", status="failed", error=result.error)
            result.finished_at = _now_iso()
            result.duration_ms = int((time.perf_counter() - start_time) * 1000)
            result.sources = source_metrics
            result.steps = step_metrics
            result.lineage = lineage
            self._persist(result, spec)
            self._append_ledger(spec, result)
            raise
        except Exception as exc:  # noqa: BLE001
            result.status = "failed"
            result.error = f"{type(exc).__name__}: {exc}"
            self._emit("run_failed", status="failed", error=result.error)
            result.finished_at = _now_iso()
            result.duration_ms = int((time.perf_counter() - start_time) * 1000)
            result.sources = source_metrics
            result.steps = step_metrics
            result.lineage = lineage
            self._persist(result, spec)
            self._append_ledger(spec, result)
            raise ExecutionError(result.error) from exc
        finally:
            for df in cached_dfs:
                try:
                    df.unpersist()
                except Exception:  # noqa: BLE001
                    pass