from __future__ import annotations

from typing import Any

from hepflow.model.plan import ExecutionNode, ExecutionPlan
from hepflow.model.plan_applicability import (
    active_plan_nodes_for_dataset,
    node_applies_to_plan_dataset,
    resolve_active_input_ref,
)
from hepflow.registry.node_specs import component_spec_for_node


def inactive_inputs_behavior_for_node(
    plan: ExecutionPlan,
    node: ExecutionNode,
) -> str:
    if node.role not in ("transform", "sink"):
        return "error"
    spec = component_spec_for_node(node, plan.registry)
    if spec is None:
        return "error"
    raw = spec.input.get("inactive_inputs") if isinstance(spec.input, dict) else None
    if raw is None:
        return "error"
    behavior = str(raw)
    if behavior in {"error", "omit"}:
        return behavior
    raise ValueError(
        f"Unsupported inactive_inputs behavior for {node.id!r}: {behavior!r}"
    )


def validate_plan_applicability(plan: ExecutionPlan) -> None:
    datasets = dict(plan.context.get("datasets") or {})
    if not datasets:
        _validate_dataset(plan, dataset=None, label="default")
        return
    for name, dataset in datasets.items():
        _validate_dataset(plan, dataset=dict(dataset or {}), label=str(name))


def _validate_dataset(
    plan: ExecutionPlan,
    *,
    dataset: dict[str, Any] | None,
    label: str,
) -> None:
    for node in active_plan_nodes_for_dataset(plan, dataset=dataset):
        inactive_inputs = inactive_inputs_behavior_for_node(plan, node)
        event_stream_inputs = _event_stream_input_count(plan, node)
        if (
            node.role == "sink"
            and str(node.params.get("when") or "") == "run_end"
            and event_stream_inputs > 1
            and inactive_inputs == "omit"
        ):
            continue
        for ref in node.inputs:
            upstream = plan.get_node(ref.node_id)
            if not node_applies_to_plan_dataset(upstream, dataset=dataset):
                if inactive_inputs == "omit":
                    continue
                if event_stream_inputs > 1:
                    raise ValueError(
                        f"node {node.id!r} has inactive required input "
                        f"{ref.node_id!r}; declare input.inactive_inputs: omit "
                        "to allow contextual omission"
                    )
            try:
                resolve_active_input_ref(plan, ref, dataset=dataset)
            except ValueError as exc:
                raise ValueError(
                    f"Unsupported applies_to graph for dataset {label!r} "
                    f"at node {node.id!r}: {exc}"
                ) from exc


def _event_stream_input_count(plan: ExecutionPlan, node: ExecutionNode) -> int:
    return sum(
        1
        for ref in node.inputs
        if ref.input_name != "dependency"
        and plan.get_node(ref.node_id).outputs.get(ref.output_name) == "event_stream"
    )


__all__ = ["inactive_inputs_behavior_for_node", "validate_plan_applicability"]
