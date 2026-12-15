"""Mode order, error policy, scope filtering and read-only ``ctx`` of ``HookManager``."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
import yaml

from hepflow.compiler.hook_bindings import resolve_hook_bindings
from hepflow.model.hooks import Hook, HookParams
from hepflow.runtime.hooks.loaders import validate_hook_params
from hepflow.runtime.hooks.manager import HookDispatchError, HookManager

_T = "tests.toy_components.hooks"
REGISTRY = {
    "hooks": {
        "toy.node": {"impl": f"{_T}:ToyNodeHook"},
        "toy.broken_observer": {"impl": f"{_T}:ToyBrokenObserver"},
        "toy.broken_augmenter": {"impl": f"{_T}:ToyBrokenAugmenter"},
        "toy.ctx_writer": {"impl": f"{_T}:ToyCtxWriter"},
        "toy.probe_modify": {"impl": f"{_T}:ToyModifyProbe"},
        "toy.probe_augment": {"impl": f"{_T}:ToyAugmentProbe"},
        "toy.watch": {"impl": f"{_T}:ToyWatchHook"},
    }
}
NODES = [SimpleNamespace(id="stage.A", meta={}), SimpleNamespace(id="stage.B", meta={})]


def _manager(*bindings: dict[str, Any]) -> HookManager:
    resolved = resolve_hook_bindings(
        list(bindings), registry_cfg=REGISTRY, node_ids=[n.id for n in NODES]
    )
    return HookManager.from_plan(SimpleNamespace(registry=REGISTRY, hooks=resolved))


def _start(manager: HookManager, ctx: dict[str, Any] | None = None) -> dict[str, Any]:
    ctx = {} if ctx is None else ctx
    manager.partition_start(partition=None, ctx=ctx)
    return ctx


def test_modify_runs_before_augment_before_observe_at_one_event() -> None:
    manager = _manager(
        {"kind": "toy.watch"},
        {"kind": "toy.probe_augment"},
        {"kind": "toy.probe_modify"},
    )
    assert _start(manager)["order"] == ["modify", "augment"]
    assert [i["kind"] for i in manager.usage_summary()["enabled"]] == [
        "toy.watch",
        "toy.probe_augment",
        "toy.probe_modify",
    ]
    bindings = manager._bindings_for_event("run.partition_start")
    assert [b.kind for b in bindings] == [
        "toy.probe_modify",
        "toy.probe_augment",
        "toy.watch",
    ]


def test_declaration_order_within_a_mode() -> None:
    manager = _manager(
        {"kind": "toy.watch", "params": {"label": "first"}},
        {"kind": "toy.watch", "params": {"label": "second"}},
    )
    bindings = manager._bindings_for_event("run.partition_start")
    assert [b.spec["params"]["label"] for b in bindings] == ["first", "second"]


def test_observe_failure_is_recorded_and_run_continues() -> None:
    manager = _manager({"kind": "toy.broken_observer"}, {"kind": "toy.probe_augment"})
    ctx = _start(manager)
    assert ctx["order"] == ["augment"]
    broken = manager.usage_summary()["enabled"][0]
    assert broken["errors"] == [
        {
            "event": "run.partition_start",
            "node": None,
            "error": "RuntimeError: observer broke",
        }
    ]


def test_augment_failure_raises_hook_dispatch_error() -> None:
    manager = _manager({"kind": "toy.broken_augmenter"})
    with pytest.raises(HookDispatchError, match="augmenter broke"):
        _start(manager)


def test_on_error_overrides_the_mode_default() -> None:
    fail = _manager({"kind": "toy.broken_observer", "on_error": "fail"})
    with pytest.raises(HookDispatchError):
        _start(fail)
    warn = _manager({"kind": "toy.broken_augmenter", "on_error": "warn"})
    _start(warn)
    assert warn.usage_summary()["enabled"][0]["errors"]


def test_observe_hook_cannot_write_ctx() -> None:
    manager = _manager({"kind": "toy.ctx_writer"})
    ctx = _start(manager)
    assert "leak" not in ctx
    [error] = manager.usage_summary()["enabled"][0]["errors"]
    assert error["error"].startswith("TypeError")


def test_at_filters_node_events() -> None:
    manager = _manager({"kind": "toy.node", "scope": "node", "at": ["stage.A"]})
    assert manager.has_event("run.before_node", node=NODES[0])
    assert not manager.has_event("run.before_node", node=NODES[1])


def test_before_node_dispatches_to_hooks_bound_to_it() -> None:
    manager = _manager({"kind": "toy.node", "scope": "node", "at": ["stage.*"]})
    manager.before_node(node=NODES[0], inputs={}, ctx={})
    manager.before_node(node=NODES[1], inputs={}, ctx={})
    assert manager.usage_summary()["enabled"][0]["calls"] == 2


def test_usage_summary_reports_mode_scope_and_errors() -> None:
    manager = _manager({"kind": "toy.broken_observer"}, {"kind": "toy.probe_modify"})
    _start(manager)
    broken, probe = manager.usage_summary()["enabled"]
    assert (broken["mode"], broken["scope"], broken["on_error"]) == (
        "observe",
        "run",
        "warn",
    )
    assert "errors" in broken
    assert (probe["mode"], "errors" in probe) == ("modify", False)


class _Tupled(HookParams):
    fields: tuple[str, ...] = ()


class _TupledHook(Hook):
    Params = _Tupled


def test_resolved_params_are_plain_data_a_plan_can_write() -> None:
    params = validate_hook_params(_TupledHook, "toy.tupled", {"fields": ["a", "b"]})

    assert params == {"fields": ["a", "b"]}
    assert yaml.safe_dump(params)
