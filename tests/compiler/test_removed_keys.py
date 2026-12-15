"""Keys that ``hooks:`` replaced fail with a message that names ``hooks:``."""

from __future__ import annotations

from typing import Any

import pytest
from tests.execution_helpers import with_stage_execution

from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.normalize_registry import normalize_registry


def test_top_level_observers_were_replaced_by_hooks(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {
        **toy_workflow,
        "observers": [{"kind": "toy.observe", "at": ["read.events"]}],
    }

    with pytest.raises(
        ValueError, match="Top-level 'observers' was replaced by 'hooks'"
    ):
        normalize_workflow(workflow)


def test_source_inspect_names_the_node_to_bind(toy_workflow: dict[str, Any]) -> None:
    workflow = {
        **toy_workflow,
        "sources": {
            "events": {"kind": "toy.source", "inspect": [{"kind": "toy.observe"}]}
        },
    }

    with pytest.raises(ValueError, match=r"at: read\.events"):
        normalize_workflow(workflow)


def test_stage_inspect_names_the_node_to_bind(toy_workflow: dict[str, Any]) -> None:
    stages = [
        dict(toy_workflow["analysis"]["stages"][0], inspect=[{"kind": "toy.observe"}])
    ]
    workflow = {**toy_workflow, "analysis": {"stages": stages}}

    with pytest.raises(
        ValueError, match=r"'inspect' was replaced by 'hooks'.*at: stage\."
    ):
        normalize_workflow(workflow)


def test_stage_execution_modifiers_name_the_node_to_bind(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = with_stage_execution(toy_workflow, {"modifiers": ["gpu.preload"]})

    with pytest.raises(
        ValueError, match=r"'execution\.modifiers' was replaced by 'hooks'"
    ):
        normalize_workflow(workflow)


@pytest.mark.parametrize("section", ["observers", "execution_modifiers"])
def test_old_registry_sections_were_merged_into_hooks(section: str) -> None:
    with pytest.raises(
        ValueError, match=rf"registry\.{section} was merged into registry\.hooks"
    ):
        normalize_registry({section: {"n": {"impl": "a:b"}}})
