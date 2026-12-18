from __future__ import annotations

from pathlib import Path
from typing import Any

import networkx as nx

from hepflow.compiler.d2_graph import lowered_graph_to_d2
from hepflow.graph_text import Edge, Node, dot, mermaid, mermaid_node_line
from hepflow.utils import write_json


def write_graph_artifacts(
    graph: nx.DiGraph,
    outdir: str | Path,
    *,
    hooks: list[dict[str, Any]] | None = None,
    with_hooks: bool = False,
) -> dict[str, str]:
    out_path = Path(outdir)
    out_path.mkdir(parents=True, exist_ok=True)

    mermaid_path = out_path / "graph.mmd"
    mermaid_path.write_text(
        _lowered_graph_to_mermaid(
            graph,
            hooks=hooks,
            with_hooks=with_hooks,
        ),
        encoding="utf-8",
    )

    dot_path = out_path / "graph.dot"
    dot_path.write_text(_lowered_graph_to_dot(graph), encoding="utf-8")

    d2_path = out_path / "graph.d2"
    d2_path.write_text(lowered_graph_to_d2(graph, hooks), encoding="utf-8")

    json_path = out_path / "graph.json"
    write_json(lowered_graph_to_json(graph), json_path)

    return {
        "graph_mermaid": str(mermaid_path),
        "graph_dot": str(dot_path),
        "graph_d2": str(d2_path),
        "graph_json": str(json_path),
    }


GRAPH_JSON_SCHEMA_VERSION = 1


def lowered_graph_to_json(graph: nx.DiGraph) -> dict[str, Any]:
    """The graph as ``graph.json``: one object per node with ``GraphNode.to_dict`` fields.

    ``payload`` (the ``repr`` of the node) is still written for readers that parse it;
    it is removed in the release after the one that introduced ``schema_version``.
    """
    return {
        "schema_version": GRAPH_JSON_SCHEMA_VERSION,
        "nodes": [
            {
                "id": node_id,
                **_json_safe_graph_value(attrs["payload"].to_dict()),
                "payload": repr(attrs["payload"]),
            }
            for node_id, attrs in graph.nodes(data=True)
        ],
        "edges": [
            {
                "source": source,
                "target": target,
                **{key: _json_safe_graph_value(value) for key, value in attrs.items()},
            }
            for source, target, attrs in graph.edges(data=True)
        ],
    }


def _json_safe_graph_value(value: Any) -> Any:
    if hasattr(value, "to_dict"):
        return _json_safe_graph_value(value.to_dict())
    if isinstance(value, dict):
        return {str(key): _json_safe_graph_value(item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_json_safe_graph_value(item) for item in value]
    if isinstance(value, str | int | float | bool) or value is None:
        return value
    return str(value)


def _lowered_graph_nodes(graph: nx.DiGraph, *, line_break: str) -> list[Node]:
    nodes: list[Node] = []
    for node_id in graph.nodes:
        payload = graph.nodes[node_id]["payload"]
        nodes.append(
            (str(node_id), line_break.join((payload.id, payload.role, payload.impl)))
        )
    return nodes


def _edge_text(edge_data: dict[str, Any]) -> str:
    output_name = edge_data.get("output") or "stream"
    return f"{output_name} -> {edge_data.get('input_name') or 'stream'}"


def _lowered_graph_to_mermaid(
    graph: nx.DiGraph,
    *,
    hooks: list[dict[str, Any]] | None = None,
    with_hooks: bool = False,
) -> str:
    edges: list[Edge] = [
        (
            str(upstream),
            str(downstream),
            _edge_text(edge_data),
        )
        for upstream, downstream, edge_data in graph.edges(data=True)
    ]
    hook_lines: list[str] = []
    if with_hooks and hooks:
        hook_lines.append("  subgraph Hooks")
        for index, hook in enumerate(hooks):
            kind = str(hook.get("kind") or "hook")
            events = list(hook.get("events") or [])
            event_label = ", ".join(str(event) for event in events) or "all"
            hook_lines.append(
                mermaid_node_line(f"hook_{index}_{kind}", f"{event_label}: {kind}")
            )
        hook_lines.append("  end")
    return mermaid(
        _lowered_graph_nodes(graph, line_break="<br/>"), edges, extra_lines=hook_lines
    )


def _lowered_graph_to_dot(graph: nx.DiGraph) -> str:
    edges: list[Edge] = [
        (str(upstream), str(downstream), str(edge_data.get("output") or "stream"))
        for upstream, downstream, edge_data in graph.edges(data=True)
    ]
    return dot("hepflow", _lowered_graph_nodes(graph, line_break="\\n"), edges)
