"""Characterisation of graph lowering and of the stream-state helpers of the data-flow analysis.

Written before the data-flow and lowering cleanup and green on both sides of it: the lowered graph
of two workflows (nodes, meta, edges), which input refs a node resolves to, how origins merge, and
how a source is named.
"""

from __future__ import annotations

from typing import Any

import pytest

from hepflow.compiler import source_routing
from hepflow.compiler.lower_graph import lower_workflow_to_graph
from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.stream_flow import (
    StreamRef,
    StreamState,
    _dependency_origin,
    _event_stream_dependency_states,
    _event_stream_input_states,
    _primary_input_stream_state,
    _public_origins,
    apply_data_flow_to_sources,
)
from hepflow.model.plan import ExecutionNode, ExecutionPlan, PlanInputRef

_STREAM = {"stream": "event_stream"}
_REPORT = {"report": "report"}
_ARTIFACT = {"artifact": "artifact"}


def _lowered(
    workflow: dict[str, Any],
) -> tuple[dict[str, Any], list[tuple[Any, ...]]]:
    graph = lower_workflow_to_graph(normalize_workflow(workflow))
    nodes = {
        node_id: {
            "role": data["payload"].role,
            "impl": data["payload"].impl,
            "outputs": data["payload"].outputs,
            "scope": data["payload"].execution_scope,
            "meta": data["payload"].meta,
        }
        for node_id, data in graph.nodes(data=True)
    }
    edges = sorted(
        (u, v, data["output"], data["input_name"])
        for u, v, data in graph.edges(data=True)
    )
    return nodes, edges


def _execution(**stage: Any) -> dict[str, Any]:
    return {
        "require": None,
        "prefer": "cpu",
        "fallback": None,
        "timeout": None,
        "modifiers": [],
    } | stage


def _chained_needs_workflow(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    """Chained needs, a from, attached inspect/write/observer blocks and stage execution."""
    return {
        **toy_workflow,
        "execution": {"resources": {"cpu": {"cpus": 1}}},
        "sources": {
            "events": {
                "kind": "toy.source",
                "stream_type": "event_stream",
                "inspect": [{"kind": "toy.observe"}],
            }
        },
        "analysis": {
            "stages": [
                {
                    "id": "A",
                    "op": "toy.scale",
                    "params": {"factor": 2},
                    "inspect": [{"kind": "toy.observe"}],
                    "write": [{"kind": "toy.write", "path": "a.json", "when": "final"}],
                },
                {
                    "id": "B",
                    "op": "toy.scale",
                    "params": {"factor": 3},
                    "execution": {"prefer": "cpu"},
                    "applies_to": {"eventtype": "mc"},
                },
                {"id": "C", "op": "toy.scale", "from": "A", "params": {"factor": 4}},
                {"id": "D", "op": "toy.scale", "needs": ["B"], "params": {"factor": 5}},
                {
                    "id": "W",
                    "op": "toy.write",
                    "role": "sink",
                    "needs": ["C"],
                    "params": {"path": "w.json"},
                },
            ]
        },
        "observers": [{"kind": "toy.observe", "at": ["stage.C"]}],
    }


def test_lowered_graph_of_chained_needs_from_and_attached_blocks(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = _chained_needs_workflow(toy_workflow)

    nodes, edges = _lowered(workflow)

    assert list(nodes) == [
        "read.events",
        "inspect.events.0",
        "stage.A",
        "inspect.A.0",
        "write.A.0",
        "stage.B",
        "stage.C",
        "stage.D",
        "stage.W",
        "observe.toy_observe.0.stage_C",
    ]
    assert nodes["read.events"]["meta"] == {
        "source_name": "events",
        "workflow_kind": "toy.source",
    }
    assert nodes["inspect.events.0"]["meta"] == {
        "parent_kind": "source",
        "parent_name": "events",
        "workflow_kind": "toy.observe",
    }
    assert nodes["stage.A"] == {
        "role": "transform",
        "impl": "toy.scale",
        "outputs": _STREAM,
        "scope": "partition",
        "meta": {"stage_id": "A", "workflow_op": "toy.scale"},
    }
    assert nodes["write.A.0"]["meta"] == {
        "stage_id": "A",
        "workflow_kind": "toy.write",
        "input_node": "stage.A",
    }
    assert nodes["stage.B"]["meta"] == {
        "stage_id": "B",
        "workflow_op": "toy.scale",
        "execution": _execution(),
        "applies_to": {"eventtype": "mc"},
    }
    assert nodes["stage.W"] == {
        "role": "sink",
        "impl": "toy.write",
        "outputs": _ARTIFACT,
        "scope": None,
        "meta": {"stage_id": "W", "workflow_op": "toy.write"},
    }
    assert nodes["observe.toy_observe.0.stage_C"]["meta"] == {
        "observed_node": "stage.C",
        "inserted_by": "lower_graph",
    }
    assert nodes["inspect.A.0"]["outputs"] == _REPORT
    assert edges == [
        ("read.events", "inspect.events.0", "stream", "target"),
        ("read.events", "stage.A", "stream", "stream"),
        ("stage.A", "inspect.A.0", "stream", "target"),
        ("stage.A", "stage.B", "stream", "stream"),
        ("stage.A", "stage.C", "stream", "stream"),
        ("stage.A", "write.A.0", "stream", "target"),
        ("stage.B", "stage.D", "stream", "stream"),
        ("stage.C", "observe.toy_observe.0.stage_C", "stream", "target"),
        ("stage.C", "stage.W", "stream", "target"),
    ]


def test_lowered_graph_projects_fields_and_attaches_a_render_to_a_histogram(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {
        **toy_workflow,
        "execution": {"resources": {"cpu": {"cpus": 1}}},
        "fields": {
            "pt": {"stream": "events", "branch": "Jet_pt"},
            "pt2": {"stream": "events", "branch": "Jet_pt"},
            "eta": {"stream": "events", "branch": "Jet_eta"},
        },
        "sources": {"events": {"kind": "toy.source", "stream_type": "event_stream"}},
        "analysis": {
            "stages": [
                {
                    "id": "H",
                    "op": "hep.hist",
                    "params": {
                        "name": "h",
                        "axes": [{"name": "pt", "source": "pt", "bins": [0, 1]}],
                    },
                    "execution": {"prefer": "cpu"},
                    "render": {"style": {"op": "hep.render.hist"}, "out": "h.png"},
                }
            ]
        },
    }

    nodes, edges = _lowered(workflow)

    assert list(nodes) == ["read.events", "project.events", "stage.H", "render.H.0"]
    assert nodes["read.events"]["meta"] == {
        "source_name": "events",
        "workflow_kind": "toy.source",
    }
    assert list(edges) == [
        ("project.events", "stage.H", "stream", "stream"),
        ("read.events", "project.events", "stream", "stream"),
        ("stage.H", "render.H.0", "hist", "target"),
    ]
    assert nodes["stage.H"]["outputs"] == {"hist": "histogram"}
    assert nodes["stage.H"]["meta"]["execution"] == _execution()
    assert nodes["render.H.0"]["meta"] == {
        "stage_id": "H",
        "style_ref": {"op": "hep.render.hist"},
        "workflow_op": "hep.render.hist",
    }
    assert nodes["render.H.0"]["outputs"] == _ARTIFACT


def _stream_node(
    node_id: str,
    *inputs: tuple[str, str],
    role: str = "transform",
    **meta: Any,
) -> ExecutionNode:
    return ExecutionNode(
        id=node_id,
        graph_node_id=node_id,
        role=role,  # type: ignore[arg-type]
        impl="toy",
        inputs=[PlanInputRef(node, "stream", name) for node, name in inputs],
        outputs={"stream": "event_stream"},
        meta=meta,
    )


def _stream_plan(*nodes: ExecutionNode) -> ExecutionPlan:
    plan = ExecutionPlan()
    for node in nodes:
        plan.add_node(node)
    return plan


def _states(*ids: str) -> dict[StreamRef, StreamState]:
    return {
        StreamRef(node_id): StreamState(StreamRef(node_id), fields=[node_id])
        for node_id in ids
    }


def _kwargs(
    plan: ExecutionPlan, node: str, active: set[str], states: Any, **extra: Any
) -> dict[str, Any]:
    return {
        "plan": plan,
        "node": plan.get_node(node),
        "active_ids": active,
        "stream_states": states,
        "dataset": None,
        "omit_inactive_inputs": False,
    } | extra


def test_primary_state_is_the_first_stream_input_even_when_it_has_no_state() -> None:
    plan = _stream_plan(
        _stream_node("a", role="source"),
        _stream_node("b", role="source"),
        _stream_node("c", ("a", "stream"), ("b", "other")),
    )
    kwargs = _kwargs(plan, "c", {"a", "b", "c"}, _states("b"))

    assert _primary_input_stream_state(**kwargs) is None
    assert [s.stream.node_id for s in _event_stream_input_states(**kwargs)] == ["b"]


def test_input_states_keep_order_and_drop_repeated_streams() -> None:
    plan = _stream_plan(
        _stream_node("a", role="source"),
        _stream_node("b", role="source"),
        _stream_node("c", ("b", "x"), ("a", "y"), ("b", "z")),
    )
    kwargs = _kwargs(plan, "c", {"a", "b", "c"}, _states("a", "b"))

    primary = _primary_input_stream_state(**kwargs)

    assert primary is not None
    assert primary.stream.node_id == "b"
    assert [s.stream.node_id for s in _event_stream_input_states(**kwargs)] == [
        "b",
        "a",
    ]


def test_dependency_inputs_are_not_stream_inputs_and_the_reverse() -> None:
    plan = _stream_plan(
        _stream_node("a", role="source"),
        _stream_node("b", role="source"),
        _stream_node("c", ("a", "dependency"), ("b", "stream")),
    )
    kwargs = _kwargs(plan, "c", {"a", "b", "c"}, _states("a", "b"))

    primary = _primary_input_stream_state(**kwargs)

    assert primary is not None
    assert primary.stream.node_id == "b"
    assert [s.stream.node_id for s in _event_stream_input_states(**kwargs)] == ["b"]
    assert [s.stream.node_id for s in _event_stream_dependency_states(**kwargs)] == [
        "a"
    ]


def test_an_inactive_input_is_omitted_or_an_error_when_there_is_more_than_one() -> None:
    plan = _stream_plan(
        _stream_node("a", role="source"),
        _stream_node("b", role="source"),
        _stream_node("c", ("a", "x"), ("b", "y")),
        _stream_node("d", ("a", "dependency"), ("b", "dependency")),
    )
    active = {"b", "c", "d"}

    omitted = _kwargs(plan, "c", active, _states("a", "b"), omit_inactive_inputs=True)
    assert [s.stream.node_id for s in _event_stream_input_states(**omitted)] == ["b"]

    strict = _kwargs(plan, "c", active, _states("a", "b"))
    with pytest.raises(ValueError, match="has inactive required input 'a'"):
        _event_stream_input_states(**strict)
    with pytest.raises(ValueError, match="has inactive required input 'a'"):
        _primary_input_stream_state(**strict)

    omitted_dep = _kwargs(
        plan, "d", active, _states("a", "b"), omit_inactive_inputs=True
    )
    assert [
        s.stream.node_id for s in _event_stream_dependency_states(**omitted_dep)
    ] == ["b"]


def _state(node: str, origins: dict[str, dict[str, Any]]) -> StreamState:
    return StreamState(StreamRef(node), origins=origins)


def test_dependency_origin_ignores_source_and_alias_and_scopes_distinct_origins() -> (
    None
):
    produced = {"kind": "transform", "node": "stage.A"}
    other = {"kind": "transform", "node": "stage.B"}
    states = [
        _state("s", {"f": {"kind": "source", "stream": "s", "branch": "f"}}),
        _state("a", {"f": dict(produced), "g": {"kind": "alias", "stream": "s"}}),
        _state("a2", {"f": dict(produced)}),
        _state("b", {"f": dict(other)}),
    ]

    assert _dependency_origin("f", states[:3]) == produced
    assert _dependency_origin("f", states) == {
        "kind": "stream_scoped",
        "origins": [produced, other],
    }
    assert _dependency_origin("g", states) is None
    assert _dependency_origin("missing", states) is None


def test_public_origins_are_sorted_unique_and_scoped_when_they_differ() -> None:
    one = {"kind": "transform", "node": "stage.A", "meta": {"k": [1, 2]}}
    same = {"kind": "transform", "meta": {"k": [1, 2]}, "node": "stage.A"}
    other = {"kind": "transform", "node": "stage.B"}
    states = {
        StreamRef("a"): _state("a", {"z": dict(one), "f": dict(one)}),
        StreamRef("b"): _state("b", {"z": dict(same), "f": dict(other)}),
    }

    public = _public_origins(states)

    assert list(public) == ["f", "z"]
    assert public["z"] == one
    assert public["f"] == {"kind": "stream_scoped", "origins": [one, other]}


@pytest.mark.parametrize(
    ("node_id", "meta", "name"),
    [("read.events", {}, "events"), ("read.x", {"source_name": "named"}, "named")],
)
def test_a_source_is_named_by_its_meta_or_its_node_id(
    node_id: str, meta: dict[str, Any], name: str
) -> None:
    source = _stream_node(node_id, role="source", **meta)
    source.params["branches"] = ["keep", "g*"]
    plan = _stream_plan(source)
    plan.data_flow = {
        "required_sources": {name: {"branches": ["keep", "extra", "glob*"]}}
    }

    apply_data_flow_to_sources(plan)

    assert source.params["branches"] == ["keep", "extra"]
    assert source_routing.primary_stream_id(plan) == name
