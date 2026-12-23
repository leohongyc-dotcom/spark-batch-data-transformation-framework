"""Live demo server: run a real pipeline and stream its events to the browser.

Start with ``python demo/live/server.py`` (or ``demo/live/start.ps1`` on Windows),
then open http://127.0.0.1:8777.

The page drives the actual ``PipelineEngine``: nothing is mocked. Each execution
event comes from the engine's ``event_hook`` and is forwarded over SSE.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse, StreamingResponse

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / "configs" / "demo_live.yaml"
DATA_DIR = ROOT / "data" / "demo_live"
PAGE = Path(__file__).with_name("page.html")
HOST = "127.0.0.1"
PORT = int(os.environ.get("STF_DEMO_PORT", "8777"))

_subscribers: set[asyncio.Queue] = set()
_loop: asyncio.AbstractEventLoop | None = None
_state: dict[str, Any] = {"running": False, "last": None, "key": None}


# ----------------------------------------------------------------------------
# event fan-out
# ----------------------------------------------------------------------------

_shared_spark = None


def _shared_session(spec: Any) -> Any:
    """Keep one SparkSession alive across demo runs: the second run skips JVM startup."""
    global _shared_spark
    if _shared_spark is None:
        from pyspark.sql import SparkSession

        broadcast({"type": "demo_note", "message": "首次运行：正在创建 SparkSession（约 20-30 秒）…"})
        _shared_spark = (
            SparkSession.builder.appName(spec.spark.app_name)
            .master(spec.spark.master or "local[2]")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    return _shared_spark


def broadcast(event: dict[str, Any]) -> None:
    """Thread-safe push of one execution event to every connected browser."""
    if _loop is None:
        return
    payload = json.dumps(event, ensure_ascii=False, default=str)
    for queue in list(_subscribers):
        try:
            _loop.call_soon_threadsafe(queue.put_nowait, payload)
        except RuntimeError:  # loop is shutting down
            return


def _worker(key: str | None, force: bool) -> None:
    from spark_transform_framework.config import load_pipeline
    from spark_transform_framework.engine import PipelineEngine
    from spark_transform_framework.spec import IdempotencySpec

    engine: PipelineEngine | None = None
    try:
        spec = load_pipeline(CONFIG)
        if key:
            spec.idempotency = IdempotencySpec(key=key)
        if force:
            if spec.idempotency is None:
                spec.idempotency = IdempotencySpec(key="manual", strategy="rerun")
            else:
                spec.idempotency.strategy = "rerun"
        engine = PipelineEngine(
            spark=_shared_session(spec),
            runs_dir=DATA_DIR / "runs",
            lineage_dir=DATA_DIR / "lineage",
            event_hook=broadcast,
        )
        result = engine.run(spec)
        _state["last"] = result.to_dict(include_lineage=False)
    except Exception as exc:  # noqa: BLE001 - surfaced to the browser
        _state["last"] = {"status": "failed", "error": f"{type(exc).__name__}: {exc}"}
        broadcast({"type": "demo_failed", "message": _state["last"]["error"]})
    finally:
        if engine is not None:
            try:
                engine.shutdown()
            except Exception:  # noqa: BLE001
                pass
        _state["running"] = False


# ----------------------------------------------------------------------------
# app
# ----------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(_: FastAPI):
    global _loop
    _loop = asyncio.get_running_loop()
    yield
    _subscribers.clear()


app = FastAPI(title="Spark 批处理框架 · 实时演示台", lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
def index() -> HTMLResponse:
    return HTMLResponse(PAGE.read_text(encoding="utf-8"))


@app.get("/api/plan")
def api_plan() -> dict[str, Any]:
    from spark_transform_framework.config import load_pipeline
    from spark_transform_framework.dag import build_plan
    from spark_transform_framework.registry import default_registry

    spec = load_pipeline(CONFIG)
    plan = build_plan(spec, default_registry())
    return {
        "config_path": str(CONFIG.relative_to(ROOT)).replace("\\", "/"),
        "plan": plan.to_dict(),
        "spark": {"app_name": spec.spark.app_name, "master": spec.spark.master},
        "sink": {
            "type": spec.sink.type,
            "path": spec.sink.path,
            "mode": spec.sink.mode,
            "partition_by": spec.sink.partition_by,
            "atomic_write": spec.sink.atomic_write,
        },
        "quality": {
            "quarantine_path": spec.quality.quarantine_path,
            "fail_on_error": spec.quality.fail_on_error,
            "rules": [rule.model_dump(exclude_none=True) for rule in spec.quality.rules],
        },
        "idempotency": (
            {"key": spec.idempotency.key, "strategy": spec.idempotency.strategy}
            if spec.idempotency
            else None
        ),
        "lineage": {"format": spec.lineage.format, "namespace": spec.lineage.namespace},
    }


@app.get("/api/state")
def api_state() -> dict[str, Any]:
    return {"running": _state["running"], "key": _state["key"], "last": _state["last"]}


@app.get("/api/ledger")
def api_ledger() -> dict[str, Any]:
    path = DATA_DIR / "runs" / "ledger.jsonl"
    entries: list[dict[str, Any]] = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line:
                try:
                    entries.append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    return {"ledger_path": str(path), "entries": entries}


@app.post("/api/run")
def api_run(payload: dict[str, Any] | None = None) -> dict[str, Any]:
    body = payload or {}
    if _state["running"]:
        raise HTTPException(status_code=409, detail="a demo run is already in progress")
    _state["running"] = True
    _state["last"] = None
    _state["key"] = body.get("key") or None
    thread = threading.Thread(
        target=_worker,
        args=(body.get("key") or None, bool(body.get("force"))),
        daemon=True,
        name="demo-runner",
    )
    thread.start()
    return {"started": True, "key": _state["key"], "force": bool(body.get("force"))}


@app.post("/api/reset")
def api_reset() -> dict[str, Any]:
    if _state["running"]:
        raise HTTPException(status_code=409, detail="stop the running demo first")
    if DATA_DIR.exists():
        shutil.rmtree(DATA_DIR, ignore_errors=True)
    _state["last"] = None
    broadcast({"type": "demo_reset"})
    return {"reset": True, "removed": str(DATA_DIR)}


@app.get("/api/stream")
async def api_stream() -> StreamingResponse:
    queue: asyncio.Queue = asyncio.Queue()
    _subscribers.add(queue)

    async def generator():
        try:
            yield ": connected\n\n"
            while True:
                try:
                    item = await asyncio.wait_for(queue.get(), timeout=15)
                except asyncio.TimeoutError:
                    yield ": ping\n\n"
                    continue
                yield f"data: {item}\n\n"
        finally:
            _subscribers.discard(queue)

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


def _pick_port(start: int, tries: int = 20) -> int:
    """首选端口被系统保留或占用时，顺序往后找一个能绑的。"""
    import socket

    for port in range(start, start + tries):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((HOST, port))
            except OSError:
                continue
            return port
    raise SystemExit(f"no free port in {start}-{start + tries}")


if __name__ == "__main__":
    port = _pick_port(PORT)
    if port != PORT:
        print(f"port {PORT} unavailable, falling back to {port}")
    print(f"live demo: http://{HOST}:{port}   (Ctrl+C to stop)")
    uvicorn.run(app, host=HOST, port=port, log_level="warning")
