"""``compile.node``: a hook the component spec lists runs on each node after the parameter hooks."""

from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest
from tests.builders import stage_doc, stage_plan
from tests.toy_components.compile_hooks import toy_hook_registry


def _registry(toy_registry: dict[str, Any], op: str, spec: str) -> dict[str, Any]:
    registry = deepcopy(toy_registry)
    registry["transforms"][op] = {
        "spec": f"tests.toy_components.transforms:{spec}",
        "impl": "tests.toy_components.transforms:run_toy_field_glob",
    }
    registry["hooks"] = {**registry.get("hooks", {}), **toy_hook_registry()["hooks"]}
    return registry


def _stage(op: str) -> dict[str, Any]:
    return stage_doc("Glob", op, {"fields": ["Foo_*"], "plain": []})


def test_a_node_hook_changes_the_node_and_records_its_provenance(
    toy_registry: dict[str, Any],
) -> None:
    registry = _registry(toy_registry, "toy.node_hooked", "TOY_NODE_HOOK_SPEC")

    plan = stage_plan(registry, [_stage("toy.node_hooked")], fields=["Foo_a"])

    node = plan.get_node("stage.Glob")
    assert node.params["plain"] == ["t"]
    assert node.params["fields"] == ["Foo_a"]
    assert node.meta["node_hooks"] == [{"hook": "toy.canonicalise", "tag": "t"}]


def test_a_node_hook_option_the_hook_does_not_declare_is_an_error(
    toy_registry: dict[str, Any],
) -> None:
    registry = _registry(
        toy_registry, "toy.node_hooked", "TOY_BAD_OPTION_NODE_HOOK_SPEC"
    )

    with pytest.raises(ValueError, match=r"toy\.node_hooked node hook.*'bogus'"):
        stage_plan(registry, [_stage("toy.node_hooked")], fields=["Foo_a"])


def test_a_spec_hook_without_a_compile_node_method_is_an_error(
    toy_registry: dict[str, Any],
) -> None:
    registry = _registry(toy_registry, "toy.bad_node_hook", "TOY_BAD_NODE_HOOK_SPEC")

    with pytest.raises(ValueError, match=r"flow\.expand_field_glob.*compile\.node"):
        stage_plan(registry, [_stage("toy.bad_node_hook")], fields=["Foo_a"])


def test_a_node_hook_sees_the_finished_hooks_of_its_producer(
    toy_registry: dict[str, Any],
) -> None:
    registry = _registry(toy_registry, "toy.node_hooked", "TOY_NODE_HOOK_SPEC")
    registry["transforms"]["toy.reads_producer"] = {
        "spec": "tests.toy_components.transforms:TOY_READS_PRODUCER_SPEC",
        "impl": "tests.toy_components.transforms:run_toy_field_glob",
    }

    plan = stage_plan(
        registry,
        [
            stage_doc("First", "toy.node_hooked", {"fields": ["Foo_*"], "plain": []}),
            stage_doc("Second", "toy.reads_producer", {"fields": [], "plain": []}),
        ],
        fields=["Foo_a"],
    )

    assert plan.get_node("stage.Second").params["plain"] == ["t"]
    assert plan.get_node("stage.Second").meta["node_hooks"] == [
        {"hook": "toy.read_producer", "from": "stage.First"}
    ]
