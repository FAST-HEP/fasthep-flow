from __future__ import annotations

import msgspec
import pytest
from tests.toy_components.hooks import (
    ToyContextHook,
    ToyWatchHook,
    toy_function_hook,
)

from hepflow.model.hooks import Hook, on
from hepflow.runtime.hooks.loaders import (
    describe_hook,
    instantiate_hook,
    load_hook,
    validate_hook_params,
)

REGISTRY = {
    "hooks": {
        "toy.watch": {"impl": "tests.toy_components.hooks:ToyWatchHook"},
        "toy.context": {
            "impl": "tests.toy_components.hooks:ToyContextHook",
            "spec": "tests.toy_components.hook_specs:OVERRIDE_SPEC",
        },
    }
}


def test_describe_class_hook_derives_events_and_mode() -> None:
    desc = describe_hook(ToyContextHook)
    assert desc.name == "toy.context"
    assert desc.mode == "augment"
    assert desc.events == (
        "run.after_node",
        "run.before_node",
        "run.end",
        "run.partition_start",
    )
    assert desc.provides_context == ("toy_context",)
    assert "value" in desc.params_schema["$defs"]["ToyContextParams"]["properties"]


def test_describe_function_hook() -> None:
    desc = describe_hook(toy_function_hook)
    assert (desc.name, desc.mode, desc.events) == (
        "toy.function",
        "observe",
        ("run.partition_start",),
    )


def test_hook_without_events_is_rejected() -> None:
    class Silent(Hook):
        pass

    with pytest.raises(ValueError, match="binds no events"):
        describe_hook(Silent)


def test_params_defaults_are_filled() -> None:
    assert validate_hook_params(ToyWatchHook, "toy.watch", {"limit": 5}) == {
        "label": "watch",
        "limit": 5,
    }


def test_unknown_param_names_hook_and_parameter() -> None:
    with pytest.raises(ValueError, match=r"toy\.watch.*'bogus'"):
        validate_hook_params(ToyWatchHook, "toy.watch", {"bogus": 1})


def test_mistyped_param_names_hook_and_parameter() -> None:
    with pytest.raises(ValueError, match=r"toy\.watch.*'limit'"):
        validate_hook_params(ToyWatchHook, "toy.watch", {"limit": "many"})


def test_hook_without_params_rejects_any_param() -> None:
    class Plain(Hook):
        @on("run.end")
        def done(self, **_: object) -> None:
            pass

    assert validate_hook_params(Plain, "plain", {}) == {}
    with pytest.raises(ValueError, match=r"'plain'.*takes no parameters"):
        validate_hook_params(Plain, "plain", {"x": 1})


def test_registry_entry_needs_only_impl() -> None:
    impl, desc = load_hook(REGISTRY, "toy.watch")
    assert impl is ToyWatchHook
    assert desc.events == ("run.partition_end", "run.partition_start")


def test_spec_override_wins() -> None:
    _, desc = load_hook(REGISTRY, "toy.context")
    assert desc.events == ("run.partition_start",)
    assert desc.provides_context == ("overridden",)


def test_instantiate_passes_params_instance() -> None:
    hook = instantiate_hook(ToyWatchHook, {"label": "x", "limit": 1})
    assert hook.params.label == "x"
    assert instantiate_hook(toy_function_hook, {}) is toy_function_hook


def test_a_plain_struct_as_params_is_rejected() -> None:
    class Plain(msgspec.Struct):
        n: int = 1

    class Bad(Hook):
        name = "toy.bad"
        Params = Plain  # type: ignore[assignment]

        @on("run.end")
        def end(self, **kwargs): ...

    with pytest.raises(TypeError, match=r"toy\.bad.*subclass HookParams"):
        describe_hook(Bad)
