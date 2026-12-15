"""Characterisation of how builtin, profile and workflow ``execution``/``hooks`` layer."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from hepflow.compiler.context import CompileContext
from hepflow.compiler.workflow_config import WorkflowConfig, resolve_workflow_config


def _resolve(
    tmp_path: Path,
    workflow: dict[str, Any],
    profiles: dict[str, Any] | None = None,
) -> WorkflowConfig:
    directory = tmp_path / ".hepflow" / "profiles"
    directory.mkdir(parents=True)
    for name, body in (profiles or {}).items():
        (directory / f"{name}.yaml").write_text(yaml.safe_dump(body))
    context = CompileContext.from_workflow_path(tmp_path / "wf.yaml", tmp_path)
    return resolve_workflow_config(workflow, context=context)


def _use(*names: str) -> dict[str, Any]:
    return {"use": {"profiles": list(names)}}


def test_builtin_only_gives_the_defaults(tmp_path: Path) -> None:
    config = _resolve(tmp_path, {})

    execution = config.execution["execution"]
    assert execution["backend"] == "local"
    assert execution["strategy"] == "default"
    assert execution["staging"] == {"mode": "shared"}
    for key in ("partitioning", "resources", "pools", "environment", "config"):
        assert execution[key] == {}
    assert execution["profiles"] == []
    assert config.execution["provenance"]["execution_layers"] == [
        {"name": "builtin", "kind": "builtin"},
        {"name": "workflow", "kind": "workflow", "path": str(tmp_path / "wf.yaml")},
    ]
    assert config.hooks["hooks"] == [{"kind": "flow.software", "source": "builtin"}]


def test_mapping_sections_merge_key_by_key_and_later_layers_win(tmp_path: Path) -> None:
    profiles = {
        "a": {
            "execution": {
                "config": {"x": 1, "y": 1},
                "resources": {"cpu": {"cpus": 1}},
                "partitioning": {"chunk_size": 10},
            }
        },
        "b": {"execution": {"config": {"y": 2}, "resources": {"gpu": {"gpus": 1}}}},
    }
    workflow = {**_use("a", "b"), "execution": {"config": {"z": 3}}}

    execution = _resolve(tmp_path, workflow, profiles).execution["execution"]

    assert execution["config"] == {"x": 1, "y": 2, "z": 3}
    assert execution["resources"] == {"cpu": {"cpus": 1}, "gpu": {"gpus": 1}}
    assert execution["partitioning"] == {"chunk_size": 10}


def test_workflow_settings_override_the_profiles(tmp_path: Path) -> None:
    profiles = {"a": {"execution": {"backend": "dask", "strategy": "s"}}}
    workflow = {
        **_use("a"),
        "execution": {
            "backend": "local",
            "strategy": "t",
            "staging": {"mode": "transfer"},
        },
    }

    execution = _resolve(tmp_path, workflow, profiles).execution["execution"]

    assert execution["strategy"] == "t"
    assert execution["staging"] == {"mode": "transfer"}


def test_provenance_lists_the_layers_in_order_with_profile_paths(
    tmp_path: Path,
) -> None:
    profiles: dict[str, Any] = {"a": {"execution": {}}, "b": {"execution": {}}}

    config = _resolve(tmp_path, _use("a", "b"), profiles)

    for key, provenance in (
        ("execution_layers", config.execution["provenance"]),
        ("hook_layers", config.hooks["provenance"]),
    ):
        layers = provenance[key]
        assert [(layer["kind"], layer["name"]) for layer in layers] == [
            ("builtin", "builtin"),
            ("profile", "a"),
            ("profile", "b"),
            ("workflow", "workflow"),
        ]
        assert "path" not in layers[0]
        assert layers[1]["path"].endswith("a.yaml")
        assert layers[3]["path"] == str(tmp_path / "wf.yaml")


def test_hooks_dedupe_on_kind_scope_at_and_params_keeping_first_position(
    tmp_path: Path,
) -> None:
    profiles = {
        "a": {
            "hooks": [
                {"kind": "k", "events": ["run.end"], "params": {"p": 1}},
                {"kind": "j"},
            ]
        },
        "b": {"hooks": [{"kind": "k", "events": ["run.end"], "params": {"p": 1}}]},
    }
    workflow = {
        **_use("a", "b"),
        "hooks": [
            {"kind": "j", "params": {}},
            {"kind": "k", "params": {"p": 2}},
        ],
    }

    hooks = _user_hooks(_resolve(tmp_path, workflow, profiles))

    assert [(h["kind"], h.get("params"), h["source"]) for h in hooks] == [
        ("k", {"p": 1}, "profile:b"),
        ("j", {}, "workflow"),
        ("k", {"p": 2}, "workflow"),
    ]


def test_enabled_false_removes_earlier_bindings_of_that_kind(tmp_path: Path) -> None:
    profiles = {
        "a": {
            "hooks": [
                {"kind": "k", "params": {"p": 1}},
                {"kind": "k", "params": {"p": 2}},
                {"kind": "k", "scope": "partition", "params": {"p": 3}},
            ]
        }
    }
    workflow = {**_use("a"), "hooks": [{"kind": "k", "enabled": False}]}

    hooks = _user_hooks(_resolve(tmp_path, workflow, profiles))

    assert [h["params"] for h in hooks] == [{"p": 3}]


def test_the_builtin_software_hook_can_be_removed_and_rebound_with_other_params(
    tmp_path: Path,
) -> None:
    workflow = {
        "hooks": [
            {"kind": "flow.software", "enabled": False},
            {"kind": "flow.software", "params": {"git": False}},
        ]
    }

    hooks = _resolve(tmp_path, workflow, None).hooks["hooks"]

    assert [(h["kind"], h.get("params"), h["source"]) for h in hooks] == [
        ("flow.software", {"git": False}, "workflow")
    ]


def _user_hooks(config: Any) -> list[dict[str, Any]]:
    """The resolved hooks without the builtin ``flow.software`` binding."""
    return [h for h in config.hooks["hooks"] if h["source"] != "builtin"]


def test_execution_hooks_key_is_rejected_with_the_new_name(tmp_path: Path) -> None:
    cases = [
        ({"execution_hooks": [{"kind": "k"}]}, None),
        (_use("a"), {"a": {"execution_hooks": [{"kind": "k"}]}}),
    ]
    for index, (workflow, profiles) in enumerate(cases):
        with pytest.raises(ValueError, match="renamed to 'hooks'"):
            _resolve(tmp_path / str(index), workflow, profiles)


@pytest.mark.parametrize(
    ("workflow", "profiles", "message"),
    [
        ({"execution": "x"}, None, "execution must be a mapping"),
        ({"hooks": ["x"]}, None, "hooks entries must be mappings"),
        ({"hooks": [{"events": []}]}, None, "must define non-empty 'kind'"),
        (
            _use("a"),
            {"a": {"hooks": ["x"]}},
            "hooks entries must be mappings",
        ),
        (
            _use("a"),
            {"a": {"execution": {"backend": 1}}},
            "execution.backend must be a string",
        ),
    ],
)
def test_invalid_layers_are_rejected_with_a_message(
    tmp_path: Path,
    workflow: dict[str, Any],
    profiles: dict[str, Any] | None,
    message: str,
) -> None:
    with pytest.raises(ValueError, match=message):
        _resolve(tmp_path, workflow, profiles)


def test_a_profile_setting_survives_layers_that_do_not_set_it(tmp_path: Path) -> None:
    profiles = {
        "a": {
            "execution": {
                "backend": "dask",
                "strategy": "s",
                "staging": {"mode": "transfer"},
                "profiles": ["p"],
            }
        },
        "b": {"execution": {"config": {"y": 2}}},
    }
    workflow = {**_use("a", "b"), "execution": {"config": {"z": 3}}}

    execution = _resolve(tmp_path, workflow, profiles).execution["execution"]

    assert execution["backend"] == "dask"
    assert execution["strategy"] == "s"
    assert execution["staging"] == {"mode": "transfer"}
    assert execution["profiles"] == ["p"]


def test_a_later_layer_replaces_a_scalar_set_by_an_earlier_one(tmp_path: Path) -> None:
    profiles = {
        "a": {"execution": {"backend": "dask"}},
        "b": {"execution": {"backend": "htcondor"}},
    }

    execution = _resolve(tmp_path, _use("a", "b"), profiles).execution["execution"]

    assert execution["backend"] == "htcondor"


def test_a_mapping_section_must_be_a_mapping_in_every_layer(tmp_path: Path) -> None:
    profiles = {"a": {"execution": {"config": 5}}}

    with pytest.raises(ValueError, match=r"execution\.config must be a mapping"):
        _resolve(tmp_path, _use("a"), profiles)
