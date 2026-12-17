"""DAG planning: resolve references, validate parameters and topologically sort steps."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any

from pydantic import BaseModel

from .errors import ConfigError
from .registry import Transformer, TransformerRegistry
from .spec import PipelineSpec, StepSpec, SourceSpec


@dataclass
class PlannedStep:
    step: StepSpec
    transformer: Transformer
    params: BaseModel
    inputs: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.step.id,
            "type": self.step.type,
            "inputs": self.inputs,
            "cache": self.step.cache,
            "description": self.step.description,
        }


@dataclass
class ExecutionPlan:
    job: str
    sources: dict[str, SourceSpec]
    steps: list[PlannedStep] = field(default_factory=list)
    output: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "job": self.job,
            "sources": {
                name: {"type": source.type, "path": source.path}
                for name, source in self.sources.items()
            },
            "steps": [step.to_dict() for step in self.steps],
            "output": self.output,
        }


def build_plan(spec: PipelineSpec, registry: TransformerRegistry) -> ExecutionPlan:
    """Validate a PipelineSpec against a registry and build an execution plan."""
    sources = spec.resolved_sources()
    node_names = list(sources)
    step_by_id: dict[str, StepSpec] = {}
    for step in spec.transform:
        if step.id in step_by_id or step.id in sources:
            raise ConfigError(f"duplicate step id: {step.id}")
        step_by_id[step.id] = step
        node_names.append(step.id)

    planned_by_id: dict[str, PlannedStep] = {}
    for index, step in enumerate(spec.transform):
        default_input = (
            spec.transform[index - 1].id
            if index > 0
            else (next(iter(sources)) if len(sources) == 1 else None)
        )
        transformer, params = registry.validate_step(step)
        try:
            inputs = transformer.resolve_inputs(step, default_input)
        except ConfigError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise ConfigError(f"step {step.id!r}: failed to resolve inputs: {exc}") from exc
        if not inputs:
            raise ConfigError(f"step {step.id!r} has no inputs")
        for name in inputs:
            if name not in node_names:
                raise ConfigError(
                    f"step {step.id!r} references unknown input {name!r}; "
                    f"available names: {', '.join(node_names)}"
                )
        planned_by_id[step.id] = PlannedStep(
            step=step, transformer=transformer, params=params, inputs=list(inputs)
        )

    # Kahn topological sort over source aliases and step ids.
    adjacency: dict[str, list[str]] = {name: [] for name in node_names}
    indegree: dict[str, int] = {name: 0 for name in node_names}
    for step_id, planned in planned_by_id.items():
        for dep in planned.inputs:
            adjacency[dep].append(step_id)
            indegree[step_id] += 1

    queue: deque[str] = deque(name for name in node_names if indegree[name] == 0)
    ordered: list[str] = []
    while queue:
        node = queue.popleft()
        ordered.append(node)
        for child in adjacency[node]:
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)

    if len(ordered) != len(node_names):
        cycle_nodes = [name for name in node_names if indegree[name] > 0]
        raise ConfigError(f"pipeline has a dependency cycle involving: {', '.join(cycle_nodes)}")

    ordered_steps = [planned_by_id[name] for name in ordered if name in planned_by_id]

    if spec.output:
        output = spec.output
    elif spec.transform:
        output = spec.transform[-1].id
    elif len(sources) == 1:
        output = next(iter(sources))
    else:
        raise ConfigError("unable to infer output; specify pipeline.output")

    if output not in sources and output not in planned_by_id:
        raise ConfigError(f"output {output!r} is not a source alias or step id")

    return ExecutionPlan(job=spec.job, sources=sources, steps=ordered_steps, output=output)