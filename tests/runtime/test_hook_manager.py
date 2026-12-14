"""Characterisation of ``HookManager`` dispatch, error wrapping and summaries."""

from __future__ import annotations

from contextlib import contextmanager
from types import SimpleNamespace
from typing import Any

import pytest

from hepflow.model.hooks import Hook, on
from hepflow.runtime.hooks.manager import HookDispatchError, HookManager

NODE = SimpleNamespace(id="stage.A", meta={})


class _Recorder(Hook):
    mode = "augment"

    def __init__(self, name: str, log: list[str], *, fail_on: str | None = None):
        super().__init__()
        self.name = name
        self.log = log
        self.fail_on = fail_on

    def _hit(self, event: str) -> None:
        self.log.append(f"{self.name}.{event}")
        if self.fail_on == event:
            raise RuntimeError(f"{self.name} broke on {event}")

    @on("run.before_node")
    def before_node(self, **_: Any) -> None:
        self._hit("before")

    @on("run.after_node")
    def after_node(self, **_: Any) -> None:
        self._hit("after")

    @on("run.end")
    def run_end(self, **_: Any) -> None:
        self._hit("run_end")

    @on("run.around_node")
    @contextmanager
    def around_node(self, **_: Any):
        self._hit("around")
        yield


def _manager(*hooks: _Recorder, events: set[str] | None = None) -> HookManager:
    wanted = events or {
        "run.before_node",
        "run.after_node",
        "run.around_node",
        "run.end",
    }
    return HookManager([(hook, set(wanted)) for hook in hooks])


def _call_before(manager: HookManager) -> None:
    manager.before_node(node=NODE, inputs={}, ctx={})


def test_after_node_runs_in_reverse_registration_order() -> None:
    log: list[str] = []
    manager = _manager(_Recorder("a", log), _Recorder("b", log))

    _call_before(manager)
    manager.after_node(node=NODE, inputs={}, outputs={}, ctx={})

    assert log == ["a.before", "b.before", "b.after", "a.after"]


def test_hook_failure_is_wrapped_with_kind_event_and_node() -> None:
    manager = _manager(_Recorder("a", [], fail_on="before"))

    with pytest.raises(HookDispatchError) as info:
        _call_before(manager)

    error = info.value
    assert error.kind.endswith("_Recorder")
    assert (error.event, error.source, error.node_id) == (
        "run.before_node",
        "hook",
        "stage.A",
    )
    assert isinstance(error.cause, RuntimeError)
    assert "failed during before_node for node stage.A: a broke on before" in str(error)


def test_around_node_failure_is_wrapped_and_names_the_event() -> None:
    manager = _manager(_Recorder("a", [], fail_on="around"))

    with (
        pytest.raises(HookDispatchError) as info,
        manager.around_node(node=NODE, inputs={}, ctx={}),
    ):
        pass

    assert info.value.event == "run.around_node"
    assert info.value.node_id == "stage.A"


def test_events_filter_which_methods_run() -> None:
    log: list[str] = []
    manager = _manager(_Recorder("a", log), events={"run.after_node"})

    _call_before(manager)

    assert log == []
    assert manager.has_event("run.after_node", node=NODE)
    assert not manager.has_event("run.before_node", node=NODE)


def test_usage_summary_counts_calls_and_lists_global_scope() -> None:
    manager = _manager(_Recorder("a", []))
    _call_before(manager)
    _call_before(manager)

    (item,) = manager.usage_summary()["enabled"]

    assert item["calls"] == 2
    assert item["source"] == "hook"
    assert item["events"] == sorted(item["events"])
    assert item["kind"].endswith("_Recorder")


class _Summarising(Hook):
    def __init__(self, summary: dict[str, Any]) -> None:
        super().__init__()
        self._summary = summary

    def summary(self) -> dict[str, Any]:
        return self._summary


def test_run_end_merges_hook_summaries() -> None:
    manager = HookManager(
        [
            (_Summarising({"list": [1, 2], "map": {"a": 1}, "scalar": 1}), {"run.end"}),
            (_Summarising({"list": [2, 3], "map": {"b": 2}, "scalar": 2}), {"run.end"}),
            (_Summarising({"fresh": [1, 1]}), {"run.end"}),
        ]
    )
    summary: dict[str, Any] = {"list": [0], "map": {"z": 0}}
    ctx: dict[str, Any] = {}

    manager.run_end(plan=None, ctx=ctx, summary=summary)

    assert summary["list"] == [0, 1, 2, 3]
    assert summary["map"] == {"z": 0, "a": 1, "b": 2}
    assert summary["scalar"] == 2
    assert summary["fresh"] == [1]
    assert ctx["_hook_summary"] is summary["hooks"]


def test_summary_value_replaces_a_summary_entry_of_another_type() -> None:
    manager = HookManager([(_Summarising({"k": [1]}), {"run.end"})])
    summary: dict[str, Any] = {"k": "text"}

    manager.run_end(plan=None, ctx={}, summary=summary)

    assert summary["k"] == [1]
