from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from spark_transform_framework.api import create_app
from spark_transform_framework.engine import PipelineEngine


def _payload(tmp_path: Path) -> dict[str, Any]:
    source = tmp_path / "in.csv"
    source.write_text("id,amount\n1,10\n2,20\n", encoding="utf-8")
    return {
        "job": "api_test",
        "spark": {"app_name": "api_test", "shuffle_partitions": 2},
        "source": {"type": "csv", "path": str(source), "options": {"header": True, "inferSchema": True}},
        "transform": [
            {"id": "positive", "type": "filter", "condition": "amount > 0"},
            {"id": "total", "type": "aggregate", "aggs": [{"name": "n", "func": "count", "field": "*"}]},
        ],
        "sink": {"type": "parquet", "path": str(tmp_path / "out"), "mode": "overwrite"},
    }


def test_api_health_transforms_and_validate(spark: Any) -> None:
    client = TestClient(create_app(engine=PipelineEngine(spark=spark)))
    assert client.get("/health").json()["status"] == "ok"
    transforms = client.get("/api/transforms").json()["transforms"]
    assert any(item["name"] == "join" for item in transforms)

    payload = {
        "job": "validate_only",
        "source": {"type": "csv", "path": "/tmp/a.csv"},
        "transform": [{"id": "f", "type": "filter", "condition": "id > 0"}],
        "sink": {"type": "parquet", "path": "/tmp/out"},
    }
    response = client.post("/api/pipelines/validate", json=payload)
    assert response.status_code == 200
    body = response.json()
    assert body["valid"] is True
    assert body["plan"]["steps"][0]["id"] == "f"

    bad = client.post("/api/pipelines/validate", json={"job": "x", "sink": {"type": "parquet", "path": "/tmp/o"}})
    assert bad.status_code == 422


def test_api_run_and_get_run(spark: Any, tmp_path: Path) -> None:
    client = TestClient(create_app(engine=PipelineEngine(spark=spark)))
    response = client.post("/api/pipelines/run", json=_payload(tmp_path))
    assert response.status_code == 200, response.text
    result = response.json()
    assert result["status"] == "success"
    assert result["output_rows"] == 1

    run_id = result["run_id"]
    fetched = client.get(f"/api/runs/{run_id}")
    assert fetched.status_code == 200
    assert fetched.json()["run_id"] == run_id
    assert len(client.get("/api/runs").json()["runs"]) == 1


def test_api_key_protection(spark: Any) -> None:
    client = TestClient(create_app(engine=PipelineEngine(spark=spark), api_key="secret"))
    assert client.get("/api/transforms").status_code == 401
    assert client.get("/api/transforms", headers={"X-API-Key": "secret"}).status_code == 200