from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest

from hepflow.model.hook_events import EVENT_SCOPES, validate_event
from hepflow.model.hooks import (
    Hook,
    HookParams,
    default_node_output,
    hook,
    hook_methods,
    on,
)
from hepflow.model.products import OperationResult


def test_on_registers_event_on_method() -> None:
    class Probe(Hook):
        @on("run.partition_start")
        def start(self, **_: object) -> None:
            pass

    assert cast(Any, Probe.start).__hook_events__ == ("run.partition_start",)


def test_hook_methods_maps_events_in_definition_order() -> None:
    class Probe(Hook):
        @on("run.before_node")
        @on("run.after_node")
        def around(self, **_: object) -> None:
            pass

        @on("run.after_node")
        def after(self, **_: object) -> None:
            pass

    methods = hook_methods(Probe)
    assert methods["run.before_node"] == ["around"]
    assert methods["run.after_node"] == ["around", "after"]


def test_hook_methods_includes_inherited_methods() -> None:
    class Base(Hook):
        @on("run.end")
        def done(self, **_: object) -> None:
            pass

    class Child(Base):
        pass

    assert hook_methods(Child) == {"run.end": ["done"]}


def test_on_rejects_unknown_event() -> None:
    with pytest.raises(ValueError, match=r"run\.partition_start"):
        on("run.bogus")


@pytest.mark.parametrize("event", ["post.manifest_ready", "post.end"])
def test_reserved_namespace_is_not_implemented(event: str) -> None:
    with pytest.raises(ValueError, match="not implemented yet"):
        validate_event(event)


def test_node_event_scopes() -> None:
    assert EVENT_SCOPES["run.before_node"] == {"run", "partition", "node"}
    assert EVENT_SCOPES["run.end"] == {"run"}


def test_hook_defaults() -> None:
    probe = Hook()
    assert probe.mode == "observe"
    assert probe.scopes == ("run",)
    assert probe.results() == {}
    assert probe.summary() == {}


def test_function_hook_decorator_carries_attributes() -> None:
    @hook(name="toy.count", mode="augment")
    @on("run.partition_start")
    def count(*, partition: object, ctx: dict) -> None:
        pass

    assert cast(Any, count).__hook_attrs__ == {"name": "toy.count", "mode": "augment"}
    assert cast(Any, count).__hook_events__ == ("run.partition_start",)


def test_hook_builds_default_params_when_none_given() -> None:
    class P(HookParams):
        n: int = 4

    class WithParams(Hook):
        Params = P

    assert WithParams().params == P(n=4)
    assert Hook().params is None


def test_hook_with_required_params_needs_them() -> None:
    class Required(HookParams):
        n: int

    class NeedsParams(Hook):
        Params = Required

    with pytest.raises(TypeError, match="required parameters"):
        NeedsParams()
    assert NeedsParams(Required(n=2)).params.n == 2


def test_hook_params_reject_unknown_keys_in_subclasses() -> None:
    class P(HookParams):
        n: int = 1

    with pytest.raises(msgspec.ValidationError, match="unknown field"):
        msgspec.convert({"n": 1, "m": 2}, P)


@pytest.mark.parametrize(
    ("node_outputs", "outputs", "expected"),
    [
        ({"stream": "event_stream"}, {"pt": [1]}, {"pt": [1]}),
        (
            {"stream": "event_stream", "cutflow": "cutflow"},
            {"stream": 1, "cutflow": 2},
            1,
        ),
        ({"hist": "histogram", "meta": "report"}, {"hist": "h", "meta": "m"}, "h"),
        ({"a": "x", "b": "y"}, {"a": 1, "b": 2}, 1),
    ],
    ids=["single-keeps-a-dict-value", "stream-first", "hist-second", "first-otherwise"],
)
def test_default_node_output(
    node_outputs: dict[str, str], outputs: Any, expected: Any
) -> None:
    node = SimpleNamespace(id="n", outputs=node_outputs)

    assert default_node_output(node, outputs) == expected


def test_default_node_output_of_an_operation_result() -> None:
    node = SimpleNamespace(id="n", outputs={"hist": "histogram"})
    result = OperationResult(products={"hist": "h"}, product_refs=[])

    assert default_node_output(node, result) == "h"


def test_default_node_output_needs_an_output() -> None:
    with pytest.raises(ValueError, match="has no outputs"):
        default_node_output(SimpleNamespace(id="n", outputs={}), None)
