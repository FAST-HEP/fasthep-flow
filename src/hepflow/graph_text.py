"""Mermaid and Graphviz text for a graph given as labelled nodes and edges."""

from __future__ import annotations

import re
from collections.abc import Iterable, Sequence

Node = tuple[str, str]
"""A node id and its label."""
Edge = tuple[str, str, str | None]
"""Source id, target id and an optional label."""


def mermaid_id(node_id: str) -> str:
    return re.sub(r"[^0-9A-Za-z_]", "_", node_id)


def escape_mermaid(value: str) -> str:
    return (
        str(value).replace("\\", "\\\\").replace('"', "&quot;").replace("\n", "<br/>")
    )


def dot_escape(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace('"', '\\"')


def mermaid(
    nodes: Iterable[Node],
    edges: Iterable[Edge],
    *,
    extra_lines: Sequence[str] = (),
) -> str:
    """A ``flowchart TD`` with one line per node and edge, then ``extra_lines``."""
    lines = ["flowchart TD"]
    for node_id, node_label in nodes:
        lines.append(f'  {mermaid_id(node_id)}["{escape_mermaid(node_label)}"]')
    for source, target, edge_label in edges:
        arrow = "-->" if edge_label is None else f"-->|{escape_mermaid(edge_label)}|"
        lines.append(f"  {mermaid_id(source)} {arrow} {mermaid_id(target)}")
    lines.extend(extra_lines)
    return "\n".join(lines) + "\n"


def dot(name: str, nodes: Iterable[Node], edges: Iterable[Edge]) -> str:
    """A Graphviz ``digraph`` with one line per node and edge."""
    lines = [f"digraph {name} {{"]
    for node_id, node_label in nodes:
        lines.append(f'  "{dot_escape(node_id)}" [label="{dot_escape(node_label)}"];')
    for source, target, edge_label in edges:
        suffix = "" if edge_label is None else f' [label="{dot_escape(edge_label)}"]'
        lines.append(f'  "{dot_escape(source)}" -> "{dot_escape(target)}"{suffix};')
    lines.append("}")
    return "\n".join(lines) + "\n"


def mermaid_node_line(node_id: str, label: str, *, indent: str = "    ") -> str:
    """One node line, for hand-built sections such as a subgraph."""
    return f'{indent}{mermaid_id(node_id)}["{escape_mermaid(label)}"]'
