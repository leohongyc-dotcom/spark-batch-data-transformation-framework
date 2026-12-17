from __future__ import annotations

from spark_transform_framework.config import parse_pipeline
from spark_transform_framework.dag import build_plan
from spark_transform_framework.errors import ConfigError
from spark_transform_framework.registry import default_registry


def _spec(transform: list[dict], **extra):  # type: ignore[no-untyped-def]
    data = {
        "job": "dag_test",
        "sources": {
            "a": {"type": "csv", "path": "/tmp/a.csv"},
            "b": {"type": "csv", "path": "/tmp/b.csv"},
        },
        "transform": transform,
        "sink": {"type": "parquet", "path": "/tmp/out"},
    }
    data.update(extra)
    return parse_pipeline(data)


def test_plan_resolves_dependencies_and_topological_order() -> None:
    spec = _spec(
        [
            {"id": "joined", "type": "join", "left": "filtered", "right": "b", "on": ["id"]},
            {"id": "filtered", "type": "filter", "input": "a", "condition": "id > 0"},
            {"id": "agg", "type": "aggregate", "group_by": ["id"], "aggs": [{"name": "n", "func": "count"}]},
        ]
    )
    plan = build_plan(spec, default_registry())
    assert [step.step.id for step in plan.steps] == ["filtered", "joined", "agg"]
    assert plan.steps[0].inputs == ["a"]
    assert plan.steps[1].inputs == ["filtered", "b"]
    assert plan.output == "agg"


def test_cycle_is_rejected() -> None:
    spec = parse_pipeline(
        {
            "job": "cycle",
            "source": {"type": "csv", "path": "/tmp/a.csv"},
            "transform": [
                {"id": "x", "type": "filter", "input": "y", "condition": "id > 0"},
                {"id": "y", "type": "filter", "input": "x", "condition": "id > 0"},
            ],
            "sink": {"type": "parquet", "path": "/tmp/out"},
        }
    )
    try:
        build_plan(spec, default_registry())
    except ConfigError as exc:
        assert "cycle" in str(exc).lower()
    else:  # pragma: no cover
        raise AssertionError("expected cycle error")


def test_unknown_input_is_rejected() -> None:
    spec = _spec([{"id": "f", "type": "filter", "input": "missing", "condition": "id > 0"}])
    try:
        build_plan(spec, default_registry())
    except ConfigError as exc:
        assert "unknown input" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected unknown input error")


def test_bad_join_params_are_rejected_before_spark() -> None:
    spec = _spec([{"id": "j", "type": "join", "left": "a", "on": ["id"]}])
    try:
        build_plan(spec, default_registry())
    except ConfigError as exc:
        assert "join" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected join parameter error")