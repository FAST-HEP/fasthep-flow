from __future__ import annotations

import pytest

from hepflow.compiler.hook_bindings import resolve_hook_bindings

REGISTRY = {
    "hooks": {
        "toy.watch": {"impl": "tests.toy_components.hook_classes:ToyWatchHook"},
        "toy.context": {"impl": "tests.toy_components.hook_classes:ToyContextHook"},
        "toy.node": {"impl": "tests.toy_components.hook_classes:ToyNodeHook"},
    }
}
NODES = ["stage.A", "stage.B"]


def _resolve(raw: list[dict]) -> list[dict]:
    return resolve_hook_bindings(raw, registry_cfg=REGISTRY, node_ids=NODES)


def test_defaults_filled_into_binding() -> None:
    [binding] = _resolve([{"kind": "toy.watch", "source": "workflow"}])
    assert binding == {
        "kind": "toy.watch",
        "source": "workflow",
        "mode": "observe",
        "scope": "run",
        "at": [],
        "events": ["run.partition_end", "run.partition_start"],
        "params": {"label": "watch", "limit": 3},
        "on_error": "warn",
    }


def test_augment_hook_fails_the_run_by_default() -> None:
    [binding] = _resolve([{"kind": "toy.context"}])
    assert binding["mode"] == "augment"
    assert binding["on_error"] == "fail"


def test_enabled_false_drops_binding() -> None:
    assert _resolve([{"kind": "toy.watch", "enabled": False}]) == []


def test_unknown_event_for_hook_fails_at_compile() -> None:
    with pytest.raises(ValueError, match=r"toy\.watch.*run\.end"):
        _resolve([{"kind": "toy.watch", "events": ["run.end"]}])


def test_event_not_valid_for_scope_fails() -> None:
    with pytest.raises(ValueError, match=r"toy\.node.*not valid for scope 'node'"):
        _resolve(
            [
                {
                    "kind": "toy.node",
                    "scope": "node",
                    "at": ["stage.A"],
                    "events": ["run.partition_start"],
                }
            ]
        )


def test_node_scope_default_events_are_the_node_events() -> None:
    [binding] = _resolve([{"kind": "toy.node", "scope": "node", "at": ["stage.A"]}])
    assert binding["events"] == ["run.before_node"]


def test_scope_must_be_declared_by_the_hook() -> None:
    with pytest.raises(ValueError, match=r"does not support scope 'partition'"):
        _resolve([{"kind": "toy.watch", "scope": "partition"}])


def test_node_scope_requires_at() -> None:
    with pytest.raises(ValueError, match=r"needs 'at'"):
        _resolve([{"kind": "toy.node", "scope": "node"}])


def test_at_unknown_node_fails() -> None:
    with pytest.raises(ValueError, match=r"matches no node"):
        _resolve([{"kind": "toy.node", "scope": "node", "at": ["stage.Z"]}])


def test_at_accepts_glob_and_requires_node_scope() -> None:
    [binding] = _resolve([{"kind": "toy.node", "scope": "node", "at": "stage.*"}])
    assert binding["at"] == ["stage.*"]
    with pytest.raises(ValueError, match=r"'at' needs scope 'node'"):
        _resolve([{"kind": "toy.watch", "at": ["stage.A"]}])


def test_same_kind_twice_with_different_params_kept() -> None:
    bindings = _resolve(
        [
            {"kind": "toy.watch", "params": {"label": "a"}},
            {"kind": "toy.watch", "params": {"label": "b"}},
        ]
    )
    assert [b["params"]["label"] for b in bindings] == ["a", "b"]


def test_unknown_key_points_to_params() -> None:
    with pytest.raises(ValueError, match=r"unknown key 'label'.*params"):
        _resolve([{"kind": "toy.watch", "label": "x"}])


def test_bad_param_names_hook_and_parameter() -> None:
    with pytest.raises(ValueError, match=r"toy\.watch.*'limit'"):
        _resolve([{"kind": "toy.watch", "params": {"limit": "many"}}])


def test_unregistered_kind_is_named() -> None:
    with pytest.raises(ValueError, match=r"'toy.missing' is not registered"):
        _resolve([{"kind": "toy.missing"}])
