"""Which datasets read a ``root_tree`` source's metadata only.

A schema-snapshot hook bound to a node with ``at:`` reads no data; any consumer or hook that may
read data makes the source read it. The expected answers are literals taken from the runtime decision the compiler pass replaced
(``engine._source_should_read_metadata_only``, since removed).
"""

from __future__ import annotations

from typing import Any

import pytest
from tests.builders import execution_node

import hepflow.compiler.metadata_only as module
from hepflow.compiler.metadata_only import apply_metadata_only_to_sources
from hepflow.model.hooks import Hook, on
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
UNSUPPORTED_SPEC: dict[str, Any] = {
    "name": "root_tree",
    "kind": "source",
    "input": None,
    "params": {},
}
TRANSFORM_SPEC = {"name": "hep.define", "kind": "transform", "input": {}}
NON_READING_TRANSFORM_SPEC = {
    "name": "hep.peek",
    "kind": "transform",
    "input": {"name": "stream", "reads_data": False},
}


class SnapshotHook(Hook):
    """Observe: looks at the structure of its node, never the data."""

    name = "hep.schema_snapshot"
    scopes = ("node",)
    reads_data = False

    @on("run.after_node")
    def after(self, **_: Any) -> None:
        pass


class UndeclaredHook(SnapshotHook):
    """Observe, but does not say that it skips the data."""

    name = "hep.undeclared"
    reads_data = True


class ModifyingHook(SnapshotHook):
    name = "hep.modifying"
    mode = "modify"


REGISTRY = {
    "sources": {"root_tree": {"spec": f"{__name__}:ROOT_TREE_SPEC"}},
    "transforms": {
        "hep.define": {"spec": f"{__name__}:TRANSFORM_SPEC"},
        "hep.peek": {"spec": f"{__name__}:NON_READING_TRANSFORM_SPEC"},
    },
    "hooks": {
        "hep.schema_snapshot": {"impl": f"{__name__}:SnapshotHook"},
        "hep.undeclared": {"impl": f"{__name__}:UndeclaredHook"},
        "hep.modifying": {"impl": f"{__name__}:ModifyingHook"},
    },
}


def _metadata_only_datasets(plan: ExecutionPlan) -> list[str]:
    apply_metadata_only_to_sources(plan)
    return list(plan.get_node("read.events").meta.get("metadata_only_datasets", []))


def _decision(plan: ExecutionPlan, dataset: dict[str, Any]) -> bool:
    return dataset["name"] in _metadata_only_datasets(plan)


def _source_plan(
    nodes: list[ExecutionNode], hooks: list[dict[str, Any]] | None = None
) -> ExecutionPlan:
    plan = ExecutionPlan()
    plan.registry = REGISTRY
    plan.context = {"datasets": {MC["name"]: MC, DATA["name"]: DATA}}
    plan.add_node(
        execution_node(
            "read.events",
            role="source",
            impl="root_tree",
            outputs={"stream": "event_stream"},
        )
    )
    for node in nodes:
        plan.add_node(node)
    plan.hooks = list(hooks or [])
    return plan


def _hook(at: str, kind: str = "hep.schema_snapshot") -> dict[str, Any]:
    return {
        "kind": kind,
        "source": None,
        "mode": "modify" if kind == "hep.modifying" else "observe",
        "scope": "node",
        "at": [at],
        "events": ["run.after_node"],
        "params": {},
        "on_error": "warn",
    }


def _transform(
    upstream: str,
    *,
    output: str = "stream",
    meta: dict[str, Any] | None = None,
    node_id: str = "stage.Derived",
    impl: str = "hep.define",
) -> ExecutionNode:
    return execution_node(
        node_id,
        role="transform",
        impl=impl,
        inputs=[
            PlanInputRef(node_id=upstream, output_name=output, input_name="stream")
        ],
        outputs={"stream": "event_stream"},
        meta=dict(meta or {}),
    )


def test_a_schema_snapshot_hook_alone_reads_metadata_only() -> None:
    plan = _source_plan([], [_hook("read.events")])

    assert _decision(plan, MC) is True


def test_a_transform_on_the_stream_reads_data() -> None:
    plan = _source_plan([_transform("read.events")])

    assert _decision(plan, MC) is False


def test_a_hook_and_a_transform_on_the_stream_read_data() -> None:
    plan = _source_plan([_transform("read.events")], [_hook("read.events")])

    assert _decision(plan, MC) is False


def test_a_transform_that_declares_it_skips_the_data_keeps_the_source_metadata_only() -> (
    None
):
    plan = _source_plan(
        [_transform("read.events", impl="hep.peek")], [_hook("stage.Derived")]
    )

    assert _decision(plan, MC) is True


def test_a_hook_that_does_not_declare_reads_data_false_reads_data() -> None:
    plan = _source_plan([], [_hook("read.events", "hep.undeclared")])

    assert _decision(plan, MC) is False


def test_a_modify_hook_reads_data_even_when_it_declares_otherwise() -> None:
    plan = _source_plan([], [_hook("read.events", "hep.modifying")])

    assert _decision(plan, MC) is False


def test_a_reading_hook_downstream_of_a_non_reading_node_reads_data() -> None:
    plan = _source_plan(
        [_transform("read.events", impl="hep.peek")],
        [_hook("stage.Derived", "hep.undeclared")],
    )

    assert _decision(plan, MC) is False


def test_a_source_without_consumers_or_hooks_reads_data() -> None:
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
        [_transform("read.events", meta=ONLY_MC)], [_hook("read.events")]
    )

    assert _decision(plan, dataset) is expected


def test_component_spec_is_found_for_sources() -> None:
    plan = _source_plan([])
    plan.registry = {
        "sources": {
            "root_tree": {"spec": "tests.toy_components.sources:TOY_SOURCE_SPEC"}
        }
    }

    spec = component_spec_for_node(plan.get_node("read.events"), plan.registry)

    assert spec is not None
    assert spec.kind == "source"


def test_component_spec_is_none_without_a_registry_entry() -> None:
    plan = _source_plan([])
    plan.registry = {}

    assert component_spec_for_node(plan.get_node("read.events"), plan.registry) is None


def test_the_list_holds_every_dataset_that_reads_metadata_only_sorted() -> None:
    plan = _source_plan([], [_hook("read.events")])

    assert _metadata_only_datasets(plan) == ["data_a", "mc_a"]


def test_a_source_without_a_metadata_only_param_is_left_alone() -> None:
    plan = _source_plan([], [_hook("read.events")])
    plan.registry = {
        **REGISTRY,
        "sources": {"root_tree": {"spec": f"{__name__}:UNSUPPORTED_SPEC"}},
    }

    assert _metadata_only_datasets(plan) == []
    assert "metadata_only_datasets" not in plan.get_node("read.events").meta


def test_the_old_reads_events_key_is_not_honoured() -> None:
    plan = _source_plan([_transform("read.events", impl="hep.legacy")])
    plan.registry = {
        **REGISTRY,
        "transforms": {"hep.legacy": {"spec": f"{__name__}:LEGACY_SPEC"}},
    }

    assert _metadata_only_datasets(plan) == []


LEGACY_SPEC = {
    "name": "hep.legacy",
    "kind": "transform",
    "input": {"name": "stream", "reads_events": False},
}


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
            [_transform("read.events", meta=ONLY_MC)], [_hook("read.events")]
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
