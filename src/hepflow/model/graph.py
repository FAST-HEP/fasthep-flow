from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

import networkx as nx

Role = Literal["source", "transform", "observer", "sink"]
ExecutionScope = Literal["partition", "global"]


@dataclass(slots=True)
class GraphNode:
    """
    Payload stored on each graph node.
    """

    id: str
    role: Role
    impl: str
    params: dict[str, Any] = field(default_factory=dict)
    outputs: dict[str, str] = field(default_factory=dict)
    execution_scope: ExecutionScope | None = None
    meta: dict[str, Any] = field(default_factory=dict)


def new_graph() -> nx.DiGraph:
    """
    Create an empty directed graph for the lowered IR.

    Node attributes:
      payload: GraphNode

    Edge attributes:
      output: upstream output port name
      input_name: downstream input name
    """
    return nx.DiGraph()


def add_graph_node(graph: nx.DiGraph, node: GraphNode) -> None:
    if node.id in graph:
        raise ValueError(f"Duplicate graph node id: {node.id}")
    graph.add_node(node.id, payload=node)


def add_graph_edge(
    graph: nx.DiGraph,
    upstream: str,
    downstream: str,
    *,
    output: str = "stream",
    input_name: str = "stream",
) -> None:
    if upstream not in graph:
        raise KeyError(f"Unknown upstream node: {upstream}")
    if downstream not in graph:
        raise KeyError(f"Unknown downstream node: {downstream}")

    if graph.has_edge(upstream, downstream):
        existing = graph.edges[upstream, downstream]
        existing_output = str(existing.get("output") or "stream")
        existing_input_name = str(existing.get("input_name") or "stream")
        if (existing_output, existing_input_name) == ("stream", "dependency"):
            existing["output"] = output
            existing["input_name"] = input_name
        return

    graph.add_edge(
        upstream,
        downstream,
        output=output,
        input_name=input_name,
    )


def get_graph_node(graph: nx.DiGraph, node_id: str) -> GraphNode:
    try:
        return graph.nodes[node_id]["payload"]
    except KeyError as exc:
        raise KeyError(f"Unknown graph node id: {node_id}") from exc
