"""Command line interface for the framework."""

from __future__ import annotations

import argparse
import json
import sys
from typing import Any

from .config import load_pipeline
from .dag import build_plan
from .engine import PipelineEngine
from .errors import ConfigError, DataQualityError, FrameworkError
from .registry import default_registry
from .spec import IdempotencySpec


def _print_json(data: Any) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2))


def cmd_list_transforms(_: argparse.Namespace) -> int:
    registry = default_registry()
    for descriptor in registry.list_descriptors():
        print(f"{descriptor['name']:<16} {descriptor['description']}")
    return 0


def cmd_validate(args: argparse.Namespace) -> int:
    try:
        spec = load_pipeline(args.config)
        plan = build_plan(spec, default_registry())
    except ConfigError as exc:
        print(f"[config error] {exc}", file=sys.stderr)
        return 2
    if args.json:
        _print_json({"valid": True, "plan": plan.to_dict()})
    else:
        print(f"OK  job={plan.job}  steps={len(plan.steps)}  output={plan.output}")
        for step in plan.steps:
            print(f"  {step.step.id:<24} {step.step.type:<14} <- {', '.join(step.inputs)}")
    return 0


def cmd_run(args: argparse.Namespace) -> int:
    try:
        spec = load_pipeline(args.config)
    except ConfigError as exc:
        print(f"[config error] {exc}", file=sys.stderr)
        return 2
    if args.master:
        spec.spark.master = args.master
    if args.idempotency_key:
        spec.idempotency = IdempotencySpec(key=args.idempotency_key)
    if args.force:
        if spec.idempotency is None:
            spec.idempotency = IdempotencySpec(key="manual", strategy="rerun")
        else:
            spec.idempotency.strategy = "rerun"
    engine = PipelineEngine(
        runs_dir=args.runs_dir,
        lineage_dir=args.lineage_dir,
        load_entry_points=True,
    )
    try:
        result = engine.run(spec)
    except DataQualityError as exc:
        print(f"[data quality error] {exc}", file=sys.stderr)
        if exc.metrics:
            _print_json(exc.metrics)
        return 3
    except FrameworkError as exc:
        print(f"[framework error] {exc}", file=sys.stderr)
        return 1
    finally:
        engine.shutdown()
    if args.json:
        _print_json(result.to_dict())
    elif result.idempotent_skip:
        print(
            f"SKIPPED job={result.job} run_id={result.run_id} "
            f"previous_run_id={result.previous_run_id} rows={result.output_rows} "
            f"reason=idempotency_key_already_completed"
        )
    else:
        print(
            f"SUCCESS job={result.job} run_id={result.run_id} "
            f"rows={result.output_rows} duration_ms={result.duration_ms} sink={result.sink_path}"
        )
        if result.quality:
            print("quality:", json.dumps(result.quality, ensure_ascii=False))
    if args.output_json:
        with open(args.output_json, "w", encoding="utf-8") as handle:
            json.dump(result.to_dict(), handle, ensure_ascii=False, indent=2)
    return 0


def cmd_ledger(args: argparse.Namespace) -> int:
    try:
        spec = load_pipeline(args.config)
    except ConfigError as exc:
        print(f"[config error] {exc}", file=sys.stderr)
        return 2
    engine = PipelineEngine(runs_dir=args.runs_dir)
    path = engine._ledger_path(spec)
    if path is None:
        print("no idempotency section in this pipeline; nothing to show")
        return 0
    entries = [e for e in engine.read_ledger(path) if e.get("job") == spec.job]
    if args.json:
        _print_json({"ledger_path": str(path), "entries": entries})
        return 0
    print(f"ledger={path}  job={spec.job}  entries={len(entries)}")
    for entry in entries:
        print(
            f"  {entry.get('ts')}  key={entry.get('key'):<12} status={entry.get('status'):<8} "
            f"run={entry.get('run_id')} rows={entry.get('output_rows')} hash={entry.get('spec_hash')}"
        )
    return 0


def cmd_export_story(args: argparse.Namespace) -> int:
    from .story import export_story

    try:
        story = export_story(
            args.config,
            args.output,
            benchmark_path=args.benchmark,
            sample_rows=args.samples,
        )
    except FrameworkError as exc:
        print(f"[framework error] {exc}", file=sys.stderr)
        return 1
    run = story.get("run") or {}
    print(
        f"OK story={args.output} job={story.get('job')} "
        f"status={run.get('status')} output_rows={run.get('output_rows')} "
        f"trace_steps={len(story.get('trace') or [])}"
    )
    return 0


def cmd_serve(args: argparse.Namespace) -> int:
    import uvicorn

    from .api import create_app

    uvicorn.run(create_app(), host=args.host, port=args.port)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stf", description="Spark 批数据处理转换框架 — config-driven batch data transformation"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_list = sub.add_parser("list-transforms", help="List registered transformers")
    p_list.set_defaults(func=cmd_list_transforms)

    p_validate = sub.add_parser("validate", help="Validate a pipeline config without starting Spark")
    p_validate.add_argument("config")
    p_validate.add_argument("--json", action="store_true")
    p_validate.set_defaults(func=cmd_validate)

    p_run = sub.add_parser("run", help="Run a pipeline config on Spark")
    p_run.add_argument("config")
    p_run.add_argument("--master", help="Spark master, e.g. local[4] or yarn")
    p_run.add_argument("--runs-dir", help="Directory to persist run JSON reports")
    p_run.add_argument("--lineage-dir", help="Directory to persist lineage JSONL events")
    p_run.add_argument("--output-json", help="Write the run result to this JSON file")
    p_run.add_argument("--json", action="store_true", help="Print the full run result as JSON")
    p_run.add_argument(
        "--idempotency-key",
        help="Override the pipeline idempotency key (e.g. business date) for this run",
    )
    p_run.add_argument(
        "--force",
        action="store_true",
        help="Ignore a previous successful run with the same key and execute anyway",
    )
    p_run.set_defaults(func=cmd_run)

    p_ledger = sub.add_parser("ledger", help="Show the idempotency ledger of a pipeline")
    p_ledger.add_argument("config")
    p_ledger.add_argument("--runs-dir", help="Directory holding ledger.jsonl (same as run)")
    p_ledger.add_argument("--json", action="store_true")
    p_ledger.set_defaults(func=cmd_ledger)

    p_export = sub.add_parser(
        "export-story", help="Run a pipeline and export a JSON data-story snapshot for visualization"
    )
    p_export.add_argument("config")
    p_export.add_argument("--output", required=True, help="Path to write the story JSON")
    p_export.add_argument("--benchmark", help="Optional benchmark.json to embed in the story")
    p_export.add_argument("--samples", type=int, default=3, help="Sample rows per dataset (default: 3)")
    p_export.set_defaults(func=cmd_export_story)

    p_serve = sub.add_parser("serve", help="Start the FastAPI service")
    p_serve.add_argument("--host", default="127.0.0.1")
    p_serve.add_argument("--port", type=int, default=8000)
    p_serve.set_defaults(func=cmd_serve)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())