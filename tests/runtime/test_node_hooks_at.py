"""``observe`` and ``modify`` hooks bound to nodes with ``at:`` (the old observers and modifiers)."""

from __future__ import annotations

from pathlib import Path
from re import escape
from typing import Any

import pytest
from tests.builders import execution_node

from hepflow.compiler.hook_bindings import resolve_hook_bindings
from hepflow.model.plan import ExecutionPlan, PlanInputRef
from hepflow.runtime.engine import execute_plan_partition
from hepflow.runtime.hooks.manager import HookDispatchError, HookManager

_T = "tests.toy_components.hooks"
HOOKS = {
    "toy.modify": {"impl": f"{_T}:ToyModifyHook"},
    "toy.fail_before": {"impl": f"{_T}:ToyFailingModify"},
    "toy.observe": {"impl": f"{_T}:ToyObserveHook"},
    "toy.order": {"impl": f"{_T}:ToyOrderHook"},
}


def _plan(
    toy_registry: dict[str, Any], *bindings: dict[str, Any], source: str = "pt"
) -> ExecutionPlan:
    registry = {
        **toy_registry,
        "hooks": {**dict(toy_registry.get("hooks") or {}), **HOOKS},
    }
    plan = ExecutionPlan(registry=registry)
    plan.add_node(
        execution_node(
            "source.Events",
            role="source",
            impl="toy.source",
            outputs={"stream": "event_stream"},
        )
    )
    plan.add_node(
        execution_node(
            "stage.Scale",
            role="transform",
            impl="toy.scale",
            inputs=[
                PlanInputRef(
                    node_id="source.Events", output_name="stream", input_name="stream"
                )
            ],
            params={"source": source, "output": "scaled", "factor": 2},
            outputs={"stream": "event_stream"},
        )
    )
    plan.hooks = resolve_hook_bindings(
        list(bindings),
        registry_cfg={**registry},
        node_ids=[node.id for node in plan.nodes],
    )
    return plan


def _at(kind: str, **extra: Any) -> dict[str, Any]:
    return {"kind": kind, "scope": "node", "at": ["stage.Scale"], **extra}


def _run(plan: ExecutionPlan, ctx: dict[str, Any]) -> dict[tuple[str, str], Any]:
    return execute_plan_partition(
        plan, ctx=ctx, initial_values={("source.Events", "stream"): {"pt": [1, 2]}}
    )


def test_modify_hooks_run_in_declaration_order_and_mutate(
    toy_registry: dict[str, Any],
) -> None:
    plan = _plan(
        toy_registry,
        _at("toy.modify", params={"label": "A", "field": "pt_plus"}),
        _at("toy.modify", params={"label": "B"}),
        source="pt_plus",
    )
    ctx: dict[str, Any] = {"_modifier_events": []}

    stream = _run(plan, ctx)[("stage.Scale", "stream")]

    assert ctx["_modifier_events"] == [
        "A.around.enter",
        "B.around.enter",
        "A.before",
        "B.before",
        "B.after",
        "A.after",
        "B.around.exit",
        "A.around.exit",
    ]
    assert stream["scaled"] == [4, 6]
    assert stream["A_after"] is True
    assert stream["B_after"] is True


def test_a_modify_hook_runs_before_an_augment_hook_at_the_same_event(
    toy_registry: dict[str, Any],
) -> None:
    plan = _plan(
        toy_registry,
        {"kind": "toy.order", "scope": "run"},
        _at("toy.modify", params={"label": "A", "field": "pt_plus"}),
        source="pt_plus",
    )
    ctx: dict[str, Any] = {"_modifier_events": []}

    _run(plan, ctx)

    assert ctx["_modifier_events"] == [
        "A.around.enter",
        "global.around.enter",
        "A.before",
        "global.before",
        "global.after",
        "A.after",
        "global.around.exit",
        "A.around.exit",
    ]


def test_a_failing_modify_hook_fails_the_run(toy_registry: dict[str, Any]) -> None:
    plan = _plan(toy_registry, _at("toy.fail_before"))

    with pytest.raises(
        HookDispatchError,
        match=escape(
            "Error hook 'toy.fail_before' failed during before_node "
            "for node stage.Scale: before boom"
        ),
    ):
        _run(plan, {})


def test_an_at_that_matches_no_node_fails_at_compile(
    toy_registry: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match=r"'at' 'stage\.Nope' matches no node"):
        _plan(toy_registry, _at("toy.observe", at=["stage.Nope"]))


def test_an_observe_hook_sees_its_node_and_leaves_the_outputs_equal(
    toy_registry: dict[str, Any],
) -> None:
    observed = _plan(toy_registry, _at("toy.observe"))
    plain = _plan(toy_registry)
    manager = HookManager.from_plan(observed)
    assert manager.has_event("run.after_node", node=observed.get_node("stage.Scale"))

    with_hook = _run(observed, {})[("stage.Scale", "stream")]
    without = _run(plain, {})[("stage.Scale", "stream")]

    assert with_hook == without


def test_a_raising_observe_hook_warns_and_on_error_fail_restores_the_old_behaviour(
    toy_registry: dict[str, Any], tmp_path: Path
) -> None:
    plan = _plan(toy_registry, _at("toy.observe"))
    plan.registry["hooks"]["toy.observe"] = {"impl": f"{_T}:ToyObserveHook"}
    manager = HookManager.from_plan(plan)
    binding = manager.hooks[0]
    binding.hook.seen = None  # appending now raises inside the hook

    manager.after_node(
        node=plan.get_node("stage.Scale"), inputs={}, outputs={"stream": {}}, ctx={}
    )
    assert binding.errors
    assert binding.errors[0]["event"] == "run.after_node"

    strict = _plan(toy_registry, _at("toy.observe", on_error="fail"))
    manager = HookManager.from_plan(strict)
    manager.hooks[0].hook.seen = None
    with pytest.raises(HookDispatchError):
        manager.after_node(
            node=strict.get_node("stage.Scale"),
            inputs={},
            outputs={"stream": {}},
            ctx={},
        )
