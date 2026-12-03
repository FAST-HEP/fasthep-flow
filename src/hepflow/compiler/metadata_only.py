"""Decide at compile time which datasets read a source's metadata only.

A source reads metadata only for a dataset when every node downstream of it, on the graph that is
active for that dataset, declares ``input.reads_events: false`` in its registered spec (the schema
snapshot observer does). A source supports this when its spec has a ``metadata_only`` param. The
result is ``meta["metadata_only_datasets"]``, the sorted names of those datasets, on the source
node; the runtime only looks its own dataset up in it.

Which nodes are active depends on the dataset only through ``applies_to``, so datasets are grouped
by the applicability of the nodes that have one, and the graph is walked once per group.
"""

from __future__ import annotations

from hepflow.model.plan import METADATA_ONLY_DATASETS, ExecutionNode, ExecutionPlan
from hepflow.model.plan_applicability import (
    node_applies_to_plan_dataset,
    resolve_active_input_ref,
)
from hepflow.registry.node_specs import component_spec_for_node


def apply_metadata_only_to_sources(plan: ExecutionPlan) -> None:
    sources = [node for node in plan.nodes if _supports_metadata_only(plan, node)]
    datasets = dict(plan.context.get("datasets") or {})
    if not sources or not datasets:
        return

    restricted = [node for node in plan.nodes if node.meta.get("applies_to")]
    groups: dict[tuple[bool, ...], list[str]] = {}
    for name, record in datasets.items():
        signature = tuple(
            node_applies_to_plan_dataset(node, dataset=dict(record or {}))
            for node in restricted
        )
        groups.setdefault(signature, []).append(str(name))

    reads_no_events: dict[str, bool] = {}
    names_by_source: dict[str, list[str]] = {source.id: [] for source in sources}
    for names in groups.values():
        consumers = _consumers(plan, dict(datasets[names[0]] or {}))
        for source in sources:
            if _only_non_reading_consumers(plan, source, consumers, reads_no_events):
                names_by_source[source.id].extend(names)
    for source in sources:
        if names_by_source[source.id]:
            source.meta[METADATA_ONLY_DATASETS] = sorted(names_by_source[source.id])


def _supports_metadata_only(plan: ExecutionPlan, node: ExecutionNode) -> bool:
    if node.role != "source":
        return False
    spec = component_spec_for_node(node, plan.registry)
    return spec is not None and "metadata_only" in spec.params


def _consumers(
    plan: ExecutionPlan, dataset: dict[str, object]
) -> dict[str, list[ExecutionNode]]:
    """The active nodes that consume each active node, with inactive transforms bypassed."""
    consumers: dict[str, list[ExecutionNode]] = {}
    for node in plan.nodes:
        if not node_applies_to_plan_dataset(node, dataset=dataset):
            continue
        for ref in node.inputs:
            try:
                producer = resolve_active_input_ref(plan, ref, dataset=dataset).node_id
            except ValueError:
                continue
            if node not in consumers.setdefault(producer, []):
                consumers[producer].append(node)
    return consumers


def _only_non_reading_consumers(
    plan: ExecutionPlan,
    source: ExecutionNode,
    consumers: dict[str, list[ExecutionNode]],
    reads_no_events: dict[str, bool],
) -> bool:
    pending = list(consumers.get(source.id, []))
    if not pending:
        return False
    seen: set[str] = set()
    while pending:
        node = pending.pop()
        if node.id in seen:
            continue
        seen.add(node.id)
        if node.id not in reads_no_events:
            spec = component_spec_for_node(node, plan.registry)
            reads_no_events[node.id] = (
                spec is not None and spec.input.get("reads_events") is False
            )
        if not reads_no_events[node.id]:
            return False
        pending.extend(consumers.get(node.id, []))
    return True
