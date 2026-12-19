from __future__ import annotations

import json
from typing import Any

import pytest

from hepflow.compiler.graph_artifacts import (
    GRAPH_JSON_SCHEMA_VERSION,
    lowered_graph_to_json,
)
from hepflow.model.graph import GraphNode, add_graph_edge, add_graph_node, new_graph


def _node(**overrides: Any) -> GraphNode:
    values: dict[str, Any] = {
        "id": "stage.Select",
        "role": "transform",
        "impl": "hep.selection",
        "params": {"expr": "pt > 20", "cuts": [1, 2]},
        "outputs": {"stream": "events"},
        "execution_scope": "partition",
        "meta": {"source_name": "events"},
    }
    return GraphNode(**{**values, **overrides})


def test_graph_node_round_trips_through_plain_data() -> None:
    node = _node()
    data = node.to_dict()

    assert json.loads(json.dumps(data)) == data
    assert GraphNode.from_dict(data) == node
    assert (
        GraphNode.from_dict(_node(execution_scope=None).to_dict()).execution_scope
        is None
    )


@pytest.mark.parametrize(
    ("overrides", "message"),
    [({"role": "observer"}, "role"), ({"execution_scope": "run"}, "scope")],
)
def test_graph_node_from_dict_rejects_unknown_values(
    overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        GraphNode.from_dict(_node(**overrides).to_dict())


def test_graph_json_has_structured_nodes_and_the_deprecated_payload() -> None:
    graph = new_graph()
    source = _node(id="read.events", role="source", impl="root_tree", params={})
    add_graph_node(graph, source)
    add_graph_node(graph, _node())
    add_graph_edge(graph, "read.events", "stage.Select")

    document = lowered_graph_to_json(graph)

    assert document["schema_version"] == GRAPH_JSON_SCHEMA_VERSION == 1
    first, second = document["nodes"]
    assert {key: first[key] for key in source.to_dict()} == source.to_dict()
    assert second["params"] == {"expr": "pt > 20", "cuts": [1, 2]}
    assert second["payload"] == repr(_node())
    assert (
        GraphNode.from_dict({k: v for k, v in second.items() if k != "payload"})
        == _node()
    )
    assert document["edges"][0]["source"] == "read.events"
