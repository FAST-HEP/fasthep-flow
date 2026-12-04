"""Which datasets read a ``root_tree`` source's metadata only.

The expected answers are literals taken from the runtime decision the compiler pass replaced
(``engine._source_should_read_metadata_only``, since removed).
"""

from __future__ import annotations

from typing import Any

import pytest

import hepflow.compiler.metadata_only as module
from hepflow.compiler.metadata_only import apply_metadata_only_to_sources
from hepflow.model.plan import ExecutionNode, ExecutionPlan, PlanInputRef
from hepflow.registry.node_specs import component_spec_for_node

MC = {"name": "mc_a", "eventtype": "mc"}
DATA = {"name": "data_a", "eventtype": "data"}
ONLY_MC = {"applies_to": {"eventtypes": ["mc"]}}


ROOT_TREE_SPEC = {
    "name": "root_tree",
    "kind": "source",
    "input": None,
    "params": {"metadata_only": {"type": "boolean", "default": False}},
}
SNAPSHOT_SPEC = {
    "name": "hep.schema_snapshot",
    "kind": "observer",
    "input": {"name": "target", "reads_events": False},
}
UNSUPPORTED_SPEC: dict[str, Any] = {
    "name": "root_tree",
    "kind": "source",
    "input": None,
    "params": {},
}
UNDECLARED_SPEC = {"name": "hep.schema_snapshot", "kind": "observer", "input": {}}
REGISTRY = {
    "sources": {"root_tree": {"spec": f"{__name__}:ROOT_TREE_SPEC"}},
    "observers": {"hep.schema_snapshot": {"spec": f"{__name__}:SNAPSHOT_SPEC"}},
}


def _metadata_only_datasets(plan: ExecutionPlan) -> list[str]:
    apply_metadata_only_to_sources(plan)
    return list(plan.get_node("read.events").meta.get("metadata_only_datasets", []))


def _decision(plan: ExecutionPlan, dataset: dict[str, Any]) -> bool:
    return dataset["name"] in _metadata_only_datasets(plan)


def _source_plan(nodes: list[ExecutionNode]) -> ExecutionPlan:
    plan = ExecutionPlan()
    plan.registry = REGISTRY
    plan.context = {"datasets": {MC["name"]: MC, DATA["name"]: DATA}}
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
    plan = _source_plan([_observer("read.events")])

    assert _decision(plan, MC) is True


def test_a_transform_on_the_stream_reads_events() -> None:
    plan = _source_plan([_transform("read.events")])

    assert _decision(plan, MC) is False


def test_observer_and_transform_on_the_stream_read_events() -> None:
    plan = _source_plan([_observer("read.events"), _transform("read.events")])

    assert _decision(plan, MC) is False


def test_a_transform_fed_by_an_observer_report_reads_events() -> None:
    plan = _source_plan(
        [
            _observer("read.events"),
            _transform("observe.schema", output="report"),
        ]
    )

    assert _decision(plan, MC) is False


def test_a_source_without_consumers_reads_events() -> None:
    assert _decision(_source_plan([]), MC) is False


@pytest.mark.parametrize(
    ("dataset", "expected"),
    [(MC, False), (DATA, True)],
    ids=["mc", "data"],
)
def test_a_transform_for_one_event_type_only_matters_for_that_event_type(
    dataset: dict[str, Any], expected: bool
) -> None:
    plan = _source_plan(
        [_observer("read.events"), _transform("read.events", meta=ONLY_MC)]
    )

    assert _decision(plan, dataset) is expected


@pytest.mark.parametrize(
    ("dataset", "expected"),
    [(MC, False), (DATA, True)],
    ids=["mc", "data"],
)
def test_an_inactive_transform_is_bypassed_to_the_observer_behind_it(
    dataset: dict[str, Any], expected: bool
) -> None:
    plan = _source_plan(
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
    plan = _source_plan([_observer("read.events")])
    plan.registry = TOY_SPECS

    source_spec = component_spec_for_node(plan.get_node("read.events"), plan.registry)
    observer_spec = component_spec_for_node(
        plan.get_node("observe.schema"), plan.registry
    )

    assert source_spec is not None
    assert source_spec.kind == "source"
    assert observer_spec is not None
    assert observer_spec.kind == "observer"


def test_component_spec_is_none_without_a_registry_entry() -> None:
    plan = _source_plan([_observer("read.events")])
    plan.registry = {}

    assert (
        component_spec_for_node(plan.get_node("observe.schema"), plan.registry) is None
    )


def test_the_list_holds_every_dataset_that_reads_metadata_only_sorted() -> None:
    plan = _source_plan([_observer("read.events")])

    assert _metadata_only_datasets(plan) == ["data_a", "mc_a"]


def test_a_source_without_a_metadata_only_param_is_left_alone() -> None:
    plan = _source_plan([_observer("read.events")])
    plan.registry = {
        **REGISTRY,
        "sources": {"root_tree": {"spec": f"{__name__}:UNSUPPORTED_SPEC"}},
    }

    assert _metadata_only_datasets(plan) == []
    assert "metadata_only_datasets" not in plan.get_node("read.events").meta


def test_an_observer_that_does_not_declare_reads_events_reads_events() -> None:
    plan = _source_plan([_observer("read.events")])
    plan.registry = {
        **REGISTRY,
        "observers": {"hep.schema_snapshot": {"spec": f"{__name__}:UNDECLARED_SPEC"}},
    }

    assert _metadata_only_datasets(plan) == []


def test_the_graph_is_walked_once_per_applicability_signature(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    real = module._consumers

    def counting(plan: ExecutionPlan, dataset: dict[str, Any]) -> Any:
        calls.append(str(dataset.get("name")))
        return real(plan, dataset)

    monkeypatch.setattr(module, "_consumers", counting)

    def walks(count: int) -> int:
        calls.clear()
        plan = _source_plan(
            [_observer("read.events"), _transform("read.events", meta=ONLY_MC)]
        )
        plan.context = {
            "datasets": {
                f"mc_{index}": {"name": f"mc_{index}", "eventtype": "mc"}
                for index in range(count)
            }
        }
        _metadata_only_datasets(plan)
        return len(calls)

    assert walks(2) == walks(20) == 1
