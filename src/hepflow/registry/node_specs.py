from __future__ import annotations

from typing import Any

from hepflow.model.component_spec import RuntimeComponentSpec
from hepflow.model.graph import GraphNode
from hepflow.model.plan import ExecutionNode
from hepflow.registry.loaders import load_object

_SPEC_CATEGORY = {
    "source": "sources",
    "transform": "transforms",
    "observer": "observers",
    "sink": "sinks",
}


def component_spec_for_node(
    node: ExecutionNode | GraphNode,
    registry: dict[str, Any] | None,
) -> RuntimeComponentSpec | None:
    """The registered spec of ``node``'s implementation, or ``None`` when it has none."""
    category = _SPEC_CATEGORY.get(node.role)
    if category is None:
        return None
    entries = (registry or {}).get(category) or {}
    entry = entries.get(node.impl)
    if not isinstance(entry, dict):
        return None
    spec_ref = entry.get("spec")
    if not isinstance(spec_ref, str):
        return None
    return RuntimeComponentSpec.from_obj(load_object(spec_ref))


__all__ = ["component_spec_for_node"]
