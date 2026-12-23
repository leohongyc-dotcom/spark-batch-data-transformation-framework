"""REST API for validating and running pipelines.

This API is designed for local / trusted-network use: it accepts pipeline
configurations that reference file paths. Before exposing it publicly, put it
behind authentication and set ``STF_ALLOWED_BASE_DIR`` to restrict data paths.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from fastapi import Depends, FastAPI, Header, HTTPException
from starlette.concurrency import run_in_threadpool

from . import __version__
from .config import parse_pipeline
from .dag import build_plan
from .engine import PipelineEngine, RunResult
from .errors import ConfigError, DataQualityError, FrameworkError
from .registry import TransformerRegistry, default_registry


def _path_allowed(spec: Any, root: Path) -> bool:
    paths: list[str] = []
    for source in spec.resolved_sources().values():
        paths.append(source.path)
    paths.append(spec.sink.path)
    if spec.quality.quarantine_path:
        paths.append(spec.quality.quarantine_path)
    for raw in paths:
        try:
            resolved = Path(raw).resolve()
            if not resolved.is_relative_to(root):
                return False
        except Exception:  # noqa: BLE001
            return False
    return True


def create_app(
    engine: PipelineEngine | None = None,
    registry: TransformerRegistry | None = None,
    api_key: str | None = None,
) -> FastAPI:
    app_engine = engine or PipelineEngine(registry=registry or default_registry())
    app = FastAPI(
        title="Spark 批数据处理转换框架 API（Spark Batch Data Transformation Framework）",
        version=__version__,
        description="Spark 批数据处理转换框架：声明式 PySpark 批量数据转换 —— 校验配置、执行流水线、查看运行与血缘。",
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
    )
    app.state.engine = app_engine
    runs: dict[str, dict[str, Any]] = {}

    def require_key(x_api_key: str | None = Header(default=None)) -> None:
        required = api_key if api_key is not None else os.environ.get("STF_API_KEY")
        if required and x_api_key != required:
            raise HTTPException(status_code=401, detail="invalid or missing API key")

    @app.get("/health")
    async def health() -> dict[str, Any]:
        return {"status": "ok", "service": "spark-batch-data-transformation-framework", "version": __version__}

    @app.get("/api/transforms")
    async def list_transforms(_: None = Depends(require_key)) -> dict[str, Any]:
        return {"transforms": app_engine.registry.list_descriptors()}

    @app.post("/api/pipelines/validate")
    async def validate_pipeline(payload: dict[str, Any], _: None = Depends(require_key)) -> dict[str, Any]:
        try:
            spec = parse_pipeline(payload)
            plan = build_plan(spec, app_engine.registry)
        except ConfigError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {"valid": True, "plan": plan.to_dict()}

    @app.post("/api/pipelines/run")
    async def run_pipeline(payload: dict[str, Any], _: None = Depends(require_key)) -> dict[str, Any]:
        try:
            spec = parse_pipeline(payload)
        except ConfigError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

        allowed_root = os.environ.get("STF_ALLOWED_BASE_DIR")
        if allowed_root and not _path_allowed(spec, Path(allowed_root).resolve()):
            raise HTTPException(status_code=400, detail="pipeline paths are outside STF_ALLOWED_BASE_DIR")

        try:
            result: RunResult = await run_in_threadpool(app_engine.run, spec)
        except ConfigError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        except DataQualityError as exc:
            raise HTTPException(
                status_code=422,
                detail={"message": str(exc), "metrics": exc.metrics},
            ) from exc
        except FrameworkError as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        data = result.to_dict(include_lineage=False)
        runs[result.run_id] = data
        return data

    @app.get("/api/runs")
    async def list_runs(_: None = Depends(require_key)) -> dict[str, Any]:
        items = sorted(runs.values(), key=lambda item: item["started_at"], reverse=True)
        return {"runs": items}

    @app.get("/api/runs/{run_id}")
    async def get_run(run_id: str, _: None = Depends(require_key)) -> dict[str, Any]:
        if run_id not in runs:
            raise HTTPException(status_code=404, detail="run not found")
        return runs[run_id]

    return app


app = create_app()