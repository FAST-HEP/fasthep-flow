from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal, get_args

import networkx as nx

Role = Literal["source", "transform", "sink"]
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

    def to_dict(self) -> dict[str, Any]:
        """The node as plain data: the fields of ``graph.json``, without ``payload``."""
        return {
            "id": self.id,
            "role": self.role,
            "impl": self.impl,
            "params": self.params,
            "outputs": self.outputs,
            "execution_scope": self.execution_scope,
            "meta": self.meta,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> GraphNode:
        """Rebuild a node from ``to_dict`` output; an unknown role or scope raises."""
        role = data["role"]
        if role not in get_args(Role):
            raise ValueError(f"Unknown graph node role {role!r} for {data['id']!r}")
        scope = data.get("execution_scope")
        if scope is not None and scope not in get_args(ExecutionScope):
            raise ValueError(
                f"Unknown execution scope {scope!r} for graph node {data['id']!r}"
            )
        return cls(
            id=str(data["id"]),
            role=role,
            impl=str(data["impl"]),
            params=dict(data.get("params") or {}),
            outputs=dict(data.get("outputs") or {}),
            execution_scope=scope,
            meta=dict(data.get("meta") or {}),
        )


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
