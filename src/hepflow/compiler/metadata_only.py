"""Decide at compile time which datasets read a source's metadata only.

A source reads metadata only for a dataset when every node downstream of it, on the graph that is
active for that dataset, declares ``input.reads_data: false`` in its registered spec, and every hook
bound to it or to a node downstream of it (``at:``) declares ``reads_data = False`` and is an
``observe`` hook (a schema snapshot does). A source supports this when its spec has a
``metadata_only`` param. The
result is ``meta["metadata_only_datasets"]``, the sorted names of those datasets, on the source
node; the runtime only looks its own dataset up in it.

Which nodes are active depends on the dataset only through ``applies_to``, so datasets are grouped
by the applicability of the nodes that have one, and the graph is walked once per group.
"""

from __future__ import annotations

from fnmatch import fnmatchcase

from hepflow.compiler.hook_bindings import hook_registry
from hepflow.model.hook_events import run_bindings
from hepflow.model.plan import METADATA_ONLY_DATASETS, ExecutionNode, ExecutionPlan
from hepflow.model.plan_applicability import (
    node_applies_to_plan_dataset,
    resolve_active_input_ref,
)
from hepflow.registry.node_specs import component_spec_for_node
from hepflow.runtime.hooks.loaders import load_hook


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
    hook_readers, hook_watchers = _hook_readers(plan)
    names_by_source: dict[str, list[str]] = {source.id: [] for source in sources}
    for names in groups.values():
        consumers = _consumers(plan, dict(datasets[names[0]] or {}))
        for source in sources:
            if _only_non_reading_consumers(
                plan, source, consumers, reads_no_events, hook_readers, hook_watchers
            ):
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
    hook_readers: set[str],
    hook_watchers: set[str],
) -> bool:
    pending = list(consumers.get(source.id, []))
    if source.id in hook_readers:
        return False
    if not pending:  # nothing downstream, only hooks that never read the data
        return source.id in hook_watchers
    seen: set[str] = set()
    while pending:
        node = pending.pop()
        if node.id in seen:
            continue
        seen.add(node.id)
        if node.id not in reads_no_events:
            spec = component_spec_for_node(node, plan.registry)
            reads_no_events[node.id] = (
                spec is not None
                and spec.input.get("reads_data") is False
                and node.id not in hook_readers
            )
        if not reads_no_events[node.id]:
            return False
        pending.extend(consumers.get(node.id, []))
    return True


def _hook_readers(plan: ExecutionPlan) -> tuple[set[str], set[str]]:
    """Ids of nodes bound (``at:``) to a run hook that may read their data, and to hooks that never do."""
    registry = hook_registry(plan.registry)
    node_ids = [node.id for node in plan.nodes]
    readers: set[str] = set()
    watchers: set[str] = set()
    for binding in run_bindings(plan.hooks):
        patterns = [str(pattern) for pattern in binding.get("at") or []]
        if not patterns:
            continue
        _, described = load_hook(registry, str(binding["kind"]))
        matched = {
            node_id
            for node_id in node_ids
            if any(fnmatchcase(node_id, pattern) for pattern in patterns)
        }
        if described.reads_data or described.mode != "observe":
            readers |= matched
        else:
            watchers |= matched
    return readers, watchers
