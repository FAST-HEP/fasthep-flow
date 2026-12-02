"""Which datasets read a ``root_tree`` source's metadata only.

The expected answers are literals taken from the runtime decision this replaces
(``engine._source_should_read_metadata_only``), so they survive its removal.
"""

from __future__ import annotations

from typing import Any

import pytest

from hepflow.model.plan import ExecutionNode, ExecutionPlan, PlanInputRef
from hepflow.model.plan_applicability import component_spec_for_node
from hepflow.runtime.engine import _source_should_read_metadata_only

MC = {"name": "mc_a", "eventtype": "mc"}
DATA = {"name": "data_a", "eventtype": "data"}
ONLY_MC = {"applies_to": {"eventtypes": ["mc"]}}


def _decision(plan: ExecutionPlan, dataset: dict[str, Any]) -> bool:
    source = plan.get_node("read.events")
    return _source_should_read_metadata_only(plan, source, ctx={"dataset": dataset})


def _plan(nodes: list[ExecutionNode]) -> ExecutionPlan:
    plan = ExecutionPlan()
    plan.add_node(
        ExecutionNode(
            id="read.events",
            graph_node_id="read.events",
            role="source",
            impl="root_tree",
            outputs={"stream": "event_stream"},
        )
    )
    for node in nodes:
        plan.add_node(node)
    return plan


def _observer(upstream: str, *, node_id: str = "observe.schema") -> ExecutionNode:
    return ExecutionNode(
        id=node_id,
        graph_node_id=node_id,
        role="observer",
        impl="hep.schema_snapshot",
        inputs=[
            PlanInputRef(node_id=upstream, output_name="stream", input_name="target")
        ],
        outputs={"report": "report"},
    )


def _transform(
    upstream: str,
    *,
    output: str = "stream",
    meta: dict[str, Any] | None = None,
    node_id: str = "stage.Derived",
) -> ExecutionNode:
    return ExecutionNode(
        id=node_id,
        graph_node_id=node_id,
        role="transform",
        impl="hep.define",
        inputs=[
            PlanInputRef(node_id=upstream, output_name=output, input_name="stream")
        ],
        outputs={"stream": "event_stream"},
        meta=dict(meta or {}),
    )


def test_only_schema_observers_read_metadata_only() -> None:
    plan = _plan([_observer("read.events")])

    assert _decision(plan, MC) is True


def test_a_transform_on_the_stream_reads_events() -> None:
    plan = _plan([_transform("read.events")])

    assert _decision(plan, MC) is False


def test_observer_and_transform_on_the_stream_read_events() -> None:
    plan = _plan([_observer("read.events"), _transform("read.events")])

    assert _decision(plan, MC) is False


def test_a_transform_fed_by_an_observer_report_reads_events() -> None:
    plan = _plan(
        [
            _observer("read.events"),
            _transform("observe.schema", output="report"),
        ]
    )

    assert _decision(plan, MC) is False


def test_a_source_without_consumers_reads_events() -> None:
    assert _decision(_plan([]), MC) is False


@pytest.mark.parametrize(
    ("dataset", "expected"),
    [(MC, False), (DATA, True)],
    ids=["mc", "data"],
)
def test_a_transform_for_one_event_type_only_matters_for_that_event_type(
    dataset: dict[str, Any], expected: bool
) -> None:
    plan = _plan([_observer("read.events"), _transform("read.events", meta=ONLY_MC)])

    assert _decision(plan, dataset) is expected


@pytest.mark.parametrize(
    ("dataset", "expected"),
    [(MC, False), (DATA, True)],
    ids=["mc", "data"],
)
def test_an_inactive_transform_is_bypassed_to_the_observer_behind_it(
    dataset: dict[str, Any], expected: bool
) -> None:
    plan = _plan(
        [
            _transform("read.events", meta=ONLY_MC),
            _observer("stage.Derived"),
        ]
    )

    assert _decision(plan, dataset) is expected


TOY_SPECS = {
    "sources": {"root_tree": {"spec": "tests.toy_components.sources:TOY_SOURCE_SPEC"}},
    "observers": {
        "hep.schema_snapshot": {
            "spec": "tests.toy_components.observers:TOY_OBSERVER_SPEC"
        }
    },
}


def test_component_spec_is_found_for_sources_and_observers() -> None:
    plan = _plan([_observer("read.events")])
    plan.registry = TOY_SPECS

    source_spec = component_spec_for_node(plan, plan.get_node("read.events"))
    observer_spec = component_spec_for_node(plan, plan.get_node("observe.schema"))

    assert source_spec is not None
    assert source_spec.kind == "source"
    assert observer_spec is not None
    assert observer_spec.kind == "observer"


def test_component_spec_is_none_without_a_registry_entry() -> None:
    plan = _plan([_observer("read.events")])

    assert component_spec_for_node(plan, plan.get_node("observe.schema")) is None
