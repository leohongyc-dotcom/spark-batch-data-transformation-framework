"""OpenLineage-compatible run events.

The framework keeps its own compact JSONL log (``<run_id>.jsonl``) because it is
cheap to read and easy to render. For platform integration the same run is also
expressed as standards-based `OpenLineage <https://openlineage.io>`_ RunEvents
(``<run_id>.openlineage.jsonl``): one START event when the job starts and one
COMPLETE / FAIL event when it ends, carrying input datasets (sources), output
datasets (sink) and a few facets we actually own.

Only fields we can populate truthfully are emitted; unknown facets are left out
instead of being faked.
"""

from __future__ import annotations

import os
import uuid
from typing import Any
from urllib.parse import urlparse

from .spec import PipelineSpec

PRODUCER = (
    "https://github.com/leohongyc-dotcom/spark-batch-data-transformation-framework"
)
_SCHEMA_BASE = "https://openlineage.io/schema"

_JOB_TYPE_FACET = f"{_SCHEMA_BASE}/JobTypeJobFacet.json"
_SCHEMA_FACET = f"{_SCHEMA_BASE}/SchemaDatasetFacet.json"
_DATA_SOURCE_FACET = f"{_SCHEMA_BASE}/DataSourceDatasetFacet.json"
_OUTPUT_STATISTICS_FACET = f"{_SCHEMA_BASE}/OutputStatisticsOutputDatasetFacet.json"
_QUALITY_FACET = f"{PRODUCER}/blob/main/docs/facets/DataQualityMetricsFacet.json"

_FORMAT_TYPE = {"csv": "CSV", "parquet": "PARQUET", "json": "JSON"}


def _dataset_namespace(path: str) -> tuple[str, str]:
    """Return (namespace, name) for a dataset path; local paths resolve to file://."""
    parsed = urlparse(path)
    if parsed.scheme and len(parsed.scheme) > 1:
        return parsed.scheme, path
    return "file", os.path.abspath(path)


def _facet(schema_url: str, **fields: Any) -> dict[str, Any]:
    return {"_producer": PRODUCER, "_schemaURL": schema_url, **fields}


def _schema_facet(schema: list[dict[str, Any]] | None) -> dict[str, Any] | None:
    if not schema:
        return None
    fields = []
    for column in schema:
        item: dict[str, Any] = {"name": column.get("name", "")}
        if column.get("type"):
            item["type"] = column["type"]
        if column.get("nullable") is not None:
            item["description"] = "nullable" if column["nullable"] else "required"
        fields.append(item)
    return _facet(_SCHEMA_FACET, fields=fields)


def _input_dataset(
    name: str, source_type: str, path: str, schema: list[dict[str, Any]] | None
) -> dict[str, Any]:
    namespace, ds_name = _dataset_namespace(path)
    facets: dict[str, Any] = {
        "dataSource": _facet(
            _DATA_SOURCE_FACET, name=_FORMAT_TYPE.get(source_type, source_type.upper()), uri=path
        )
    }
    if (schema_facet := _schema_facet(schema)) is not None:
        facets["schema"] = schema_facet
    return {
        "namespace": namespace,
        "name": ds_name,
        "facets": facets,
        "inputFacets": {"sourceType": _facet(_DATA_SOURCE_FACET, name=source_type, uri=path)},
    }


def _output_dataset(spec: PipelineSpec, result: Any) -> dict[str, Any]:
    namespace, name = _dataset_namespace(spec.sink.path)
    facets: dict[str, Any] = {
        "dataSource": _facet(
            _DATA_SOURCE_FACET,
            name=_FORMAT_TYPE.get(spec.sink.type, spec.sink.type.upper()),
            uri=spec.sink.path,
        )
    }
    if result.output_rows is not None:
        facets["outputStatistics"] = _facet(_OUTPUT_STATISTICS_FACET, rowCount=result.output_rows)

    last_schema = None
    for step in reversed(result.steps):
        if step.schema:
            last_schema = step.schema
            break
    if (schema_facet := _schema_facet(last_schema)) is not None:
        facets["schema"] = schema_facet

    output_facets: dict[str, Any] = {}
    if result.quality:
        quality = result.quality
        output_facets["dataQualityMetrics"] = _facet(
            _QUALITY_FACET,
            rules=quality.get("rules", []),
            totalRows=quality.get("total_rows"),
            cleanRows=quality.get("clean_rows"),
            quarantinedRows=quality.get("quarantined_rows"),
            hasErrors=quality.get("has_errors"),
            quarantinePath=result.quarantine_path,
        )
    dataset: dict[str, Any] = {"namespace": namespace, "name": name, "facets": facets}
    if output_facets:
        dataset["outputFacets"] = output_facets
    return dataset


def build_run_events(spec: PipelineSpec, result: Any, *, namespace: str | None = None) -> list[dict[str, Any]]:
    """Build START + (COMPLETE|FAIL) OpenLineage RunEvents for one pipeline run."""
    job_namespace = namespace or spec.lineage.namespace
    run_uuid = str(uuid.uuid5(uuid.NAMESPACE_URL, f"{job_namespace}/{spec.job}/{result.run_id}"))
    job = {
        "namespace": job_namespace,
        "name": spec.job,
        "facets": {
            "jobType": _facet(
                _JOB_TYPE_FACET, jobType="BATCH", integration="SPARK", processingType="BATCH"
            )
        },
    }
    run = {
        "runId": run_uuid,
        "facets": {
            "spark_job": _facet(
                f"{PRODUCER}/blob/main/docs/facets/SparkJobFacet.json",
                appName=spec.spark.app_name,
                master=spec.spark.master or "local[*]",
                frameworkRunId=result.run_id,
                pipelineVersion=spec.version,
            )
        },
    }
    inputs = [
        _input_dataset(source.name, source.type, source.path, source.schema)
        for source in result.sources
    ]
    outputs = [_output_dataset(spec, result)]

    start = {
        "eventTime": result.started_at,
        "eventType": "START",
        "run": run,
        "job": job,
        "inputs": inputs,
        "outputs": outputs,
        "producer": PRODUCER,
    }
    terminal_type = "COMPLETE" if result.status == "success" else "FAIL"
    terminal: dict[str, Any] = {
        "eventTime": result.finished_at or result.started_at,
        "eventType": terminal_type,
        "run": run,
        "job": job,
        "inputs": inputs,
        "outputs": outputs,
        "producer": PRODUCER,
    }
    if result.error:
        terminal["error"] = {
            "message": result.error,
            "programmingLanguage": "PYTHON",
        }
    return [start, terminal]
