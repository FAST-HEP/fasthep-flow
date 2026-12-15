from __future__ import annotations

from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from importlib import resources
from typing import Any

import networkx as nx
from jinja2 import Environment

from hepflow.model.graph import GraphNode


@dataclass(frozen=True, slots=True)
class D2Node:
    id: str
    title: str
    role: str
    type: str
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class D2Edge:
    source: str
    target: str
    label: str
    kind: str


@dataclass(frozen=True, slots=True)
class D2Sidecar:
    """A hook drawn next to the node it is bound to (``target`` is ``None`` for run scope)."""

    id: str
    title: str
    mode: str
    target: str | None


def hook_sidecars(
    graph: nx.DiGraph, hooks: list[dict[str, Any]] | None
) -> list[D2Sidecar]:
    """One sidecar per node an ``at:`` binding matches, one per run-wide binding."""
    sidecars: list[D2Sidecar] = []
    for index, binding in enumerate(hooks or []):
        kind = str(binding.get("kind") or "hook")
        mode = str(binding.get("mode") or "observe")
        at = [str(pattern) for pattern in binding.get("at") or []]
        if not at:
            scope = str(binding.get("scope") or "run")
            sidecars.append(D2Sidecar(f"hook.{index}", f"{kind} ({scope})", mode, None))
            continue
        for node_id in graph.nodes:
            if any(fnmatchcase(str(node_id), pattern) for pattern in at):
                sidecars.append(
                    D2Sidecar(f"hook.{index}.{node_id}", kind, mode, str(node_id))
                )
    return sidecars


def lowered_graph_to_d2(
    graph: nx.DiGraph, hooks: list[dict[str, Any]] | None = None
) -> str:
    """Render a lowered compile graph as editable D2 text.

    ``hooks`` (``plan.hooks``) are drawn as dashed sidecars on the nodes they are bound to; the
    graph itself is unchanged.
    """
    nodes = [
        _normalize_node(node_id, graph.nodes[node_id]["payload"])
        for node_id in graph.nodes
    ]
    edges = [
        _normalize_edge(source, target, edge_data)
        for source, target, edge_data in graph.edges(data=True)
    ]
    template = _template()
    return template.render(
        nodes=nodes, edges=edges, sidecars=hook_sidecars(graph, hooks)
    )


def _normalize_node(node_id: str, payload: GraphNode) -> D2Node:
    meta = dict(payload.meta or {})
    meta["node_id"] = node_id
    return D2Node(
        id=node_id,
        title=_node_short_title(payload),
        role=str(payload.role),
        type=_node_type(payload),
        meta=meta,
    )


def _normalize_edge(
    source: str,
    target: str,
    edge_data: dict[str, Any],
) -> D2Edge:
    label = str(edge_data.get("output") or edge_data.get("input_name") or "")
    kind = _edge_kind(label)
    return D2Edge(
        source=source,
        target=target,
        label=label or "unknown",
        kind=kind,
    )


def _node_short_title(payload: GraphNode) -> str:
    meta = dict(payload.meta or {})
    if payload.role == "source":
        return _first_nonempty(meta.get("source_name"), payload.id)
    if payload.role == "transform":
        return _first_nonempty(meta.get("stage_id"), payload.id)
    if payload.role == "sink":
        if payload.id.startswith("render."):
            return _first_nonempty(
                meta.get("render_id"), payload.id.removeprefix("render.")
            )
        return _first_nonempty(meta.get("stage_id"), payload.id)
    return payload.id


def _node_type(payload: GraphNode) -> str:
    meta = dict(payload.meta or {})
    if payload.role == "source":
        return _first_nonempty(meta.get("workflow_kind"), payload.impl)
    if payload.role == "transform":
        return _first_nonempty(meta.get("workflow_op"), payload.impl)
    if payload.role == "sink":
        return _first_nonempty(meta.get("workflow_kind"), payload.impl)
    return payload.impl


def _edge_kind(label: str) -> str:
    value = str(label or "").strip()
    if value in {"stream", "artifact", "report"}:
        return value
    if value:
        return "product"
    return "unknown"


def _first_nonempty(*values: Any) -> str:
    for value in values:
        if isinstance(value, str) and value.strip():
            return value.strip()
    return "unknown"


def _template():
    template_text = (
        resources.files("hepflow.render.templates")
        .joinpath("compile_graph.d2.j2")
        .read_text(encoding="utf-8")
    )
    env = Environment(
        autoescape=False,
        keep_trailing_newline=True,
        trim_blocks=True,
        lstrip_blocks=True,
    )
    env.filters["d2_string"] = _d2_string
    return env.from_string(template_text)


def _d2_string(value: str) -> str:
    return '"' + str(value).replace("\\", "\\\\").replace('"', '\\"') + '"'
