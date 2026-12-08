from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from hepflow.api import make_plan_file, normalise_workflow_file
from hepflow.utils import read_yaml, write_yaml


def test_file_backed_mapping_param_accepts_inline_mapping(
    tmp_path: Path,
) -> None:
    workflow_path = _mapping_config_workflow(
        tmp_path,
        {"version": 1, "fields": {"pt": {"dtype": "float32"}}},
    )

    normalized, plan = _compiled_mapping_config(tmp_path, workflow_path)

    assert normalized["analysis"]["stages"][0]["params"]["config"] == {
        "version": 1,
        "fields": {"pt": {"dtype": "float32"}},
    }
    assert plan.get_node("stage.Config").params["config"] == {
        "version": 1,
        "fields": {"pt": {"dtype": "float32"}},
    }


@pytest.mark.parametrize(
    ("filename", "dump"),
    [
        ("config.yaml", lambda path, data: write_yaml(data, path)),
        ("config.yml", lambda path, data: write_yaml(data, path)),
        (
            "config.json",
            lambda path, data: path.write_text(json.dumps(data), encoding="utf-8"),
        ),
    ],
    ids=["yaml", "yml", "json"],
)
def test_file_backed_mapping_param_loads_supported_formats(
    tmp_path: Path, filename: str, dump: Any
) -> None:
    payload = {"version": 1, "fields": {"pt": {}}}
    dump(tmp_path / filename, payload)
    workflow_path = _mapping_config_workflow(tmp_path, filename)

    normalized, plan = _compiled_mapping_config(tmp_path, workflow_path)

    assert normalized["analysis"]["stages"][0]["params"]["config"] == filename
    assert plan.get_node("stage.Config").params["config"] == payload


def test_inline_and_external_mapping_params_normalize_identically(
    tmp_path: Path,
) -> None:
    payload = {"version": 1, "fields": {"pt": {"dtype": "float32"}}}
    external_dir = tmp_path / "external"
    external_dir.mkdir()
    write_yaml(payload, external_dir / "config.yaml")

    _inline_normalized, inline_plan = _compiled_mapping_config(
        tmp_path,
        _mapping_config_workflow(tmp_path / "inline", payload),
    )
    external_normalized, external_plan = _compiled_mapping_config(
        tmp_path,
        _mapping_config_workflow(external_dir, "config.yaml"),
    )

    assert (
        external_normalized["analysis"]["stages"][0]["params"]["config"]
        == "config.yaml"
    )
    assert (
        inline_plan.get_node("stage.Config").params["config"]
        == external_plan.get_node("stage.Config").params["config"]
    )


def test_file_backed_mapping_param_resolves_relative_to_workflow(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    (project / "configs").mkdir(parents=True)
    write_yaml(
        {"version": 1, "fields": {"eta": {}}}, project / "configs" / "mapping.yaml"
    )
    workflow_path = _mapping_config_workflow(project, "configs/mapping.yaml")

    _normalized, plan = _compiled_mapping_config(tmp_path, workflow_path)

    assert plan.get_node("stage.Config").params["config"]["fields"] == {"eta": {}}


@pytest.mark.parametrize(
    ("filename", "text"),
    [("broken.yaml", "fields: [\n"), ("broken.json", "{")],
    ids=["yaml", "json"],
)
def test_file_backed_mapping_param_reports_malformed_file(
    tmp_path: Path, filename: str, text: str
) -> None:
    (tmp_path / filename).write_text(text, encoding="utf-8")
    workflow_path = _mapping_config_workflow(tmp_path, filename)

    with pytest.raises(RuntimeError, match=r"flow\.load_mapping.*broken"):
        _compiled_mapping_config(tmp_path, workflow_path)


def test_file_backed_mapping_param_reports_missing_file(tmp_path: Path) -> None:
    workflow_path = _mapping_config_workflow(tmp_path, "missing.yaml")

    with pytest.raises(RuntimeError, match=r"flow\.load_mapping.*missing"):
        _compiled_mapping_config(tmp_path, workflow_path)


def test_file_backed_mapping_param_reports_unsupported_format(
    tmp_path: Path,
) -> None:
    (tmp_path / "config.toml").write_text("[fields]\n", encoding="utf-8")
    workflow_path = _mapping_config_workflow(tmp_path, "config.toml")

    with pytest.raises(RuntimeError, match="unsupported file format"):
        _compiled_mapping_config(tmp_path, workflow_path)


@pytest.mark.parametrize("payload", [["pt"], "pt"])
def test_file_backed_mapping_param_rejects_loaded_non_mapping(
    tmp_path: Path,
    payload: Any,
) -> None:
    write_yaml(payload, tmp_path / "config.yaml")
    workflow_path = _mapping_config_workflow(tmp_path, "config.yaml")

    with pytest.raises(ValueError, match=r"expected mapping.*config.yaml"):
        _compiled_mapping_config(tmp_path, workflow_path)


def test_file_backed_mapping_param_rejects_inline_non_mapping(
    tmp_path: Path,
) -> None:
    workflow_path = _mapping_config_workflow(tmp_path, ["pt"])

    with pytest.raises(RuntimeError, match=r"flow\.load_mapping.*got list"):
        _compiled_mapping_config(tmp_path, workflow_path)


def test_ordinary_string_params_are_never_auto_loaded(tmp_path: Path) -> None:
    write_yaml({"loaded": True}, tmp_path / "config.yaml")
    workflow_path = _config_workflow(tmp_path, "config.yaml", "toy.string_config")

    normalized = normalise_workflow_file(workflow_path, outdir=tmp_path / "build")

    assert normalized["analysis"]["stages"][0]["params"]["config"] == "config.yaml"


def test_file_backed_mapping_param_materializes_in_normalized_and_plan(
    tmp_path: Path,
) -> None:
    payload = {"version": 1, "fields": {"pt": {}}}
    write_yaml(payload, tmp_path / "config.yaml")
    workflow_path = _mapping_config_workflow(tmp_path, "config.yaml")
    build_dir = tmp_path / "build"

    normalized, plan = _compiled_mapping_config(
        tmp_path, workflow_path, outdir=build_dir
    )

    assert (
        read_yaml(build_dir / "compile" / "normalized.yaml")["analysis"]["stages"][0][
            "params"
        ]["config"]
        == "config.yaml"
    )
    assert normalized["analysis"]["stages"][0]["params"]["config"] == "config.yaml"
    assert plan.get_node("stage.Config").params["config"] == payload
    hook = plan.get_node("stage.Config").meta["compile_hooks"]["config"][0]
    assert hook["hook"] == "flow.load_mapping"
    assert hook["input"] == "config.yaml"
    assert hook["output_kind"] == "mapping"
    assert "sha256" in hook


def test_runtime_plan_does_not_require_original_mapping_file(tmp_path: Path) -> None:
    payload = {"version": 1, "fields": {"pt": {}}}
    config_path = tmp_path / "config.yaml"
    write_yaml(payload, config_path)
    workflow_path = _mapping_config_workflow(tmp_path, "config.yaml")

    _normalized, plan = _compiled_mapping_config(tmp_path, workflow_path)
    config_path.unlink()

    assert plan.get_node("stage.Config").params["config"] == payload


def _config_workflow(base_dir: Path, config: Any, op: str) -> Path:
    """A one-stage workflow whose stage ``op`` gets ``config`` as its param."""
    base_dir.mkdir(parents=True, exist_ok=True)
    workflow = {
        "version": "1.0",
        "use": {"profiles": ["tests.toy_components:registry"]},
        "sources": {"events": {"kind": "toy.source"}},
        "analysis": {
            "stages": [
                {
                    "id": "Config",
                    "op": op,
                    "params": {"config": config},
                }
            ]
        },
    }
    path = base_dir / "workflow.yaml"
    write_yaml(workflow, path)
    return path


def _mapping_config_workflow(base_dir: Path, config: Any) -> Path:
    return _config_workflow(base_dir, config, "toy.mapping_config")


def _compiled_mapping_config(
    tmp_path: Path,
    workflow_path: Path,
    *,
    outdir: Path | None = None,
) -> tuple[dict[str, Any], Any]:
    build_dir = outdir or tmp_path / f"build-{workflow_path.parent.name}"
    # The mapping files sit next to the workflow, so that directory is the project root.
    normalized = normalise_workflow_file(
        workflow_path, outdir=build_dir, root=workflow_path.parent
    )
    plan = make_plan_file(build_dir / "compile" / "normalized.yaml", outdir=build_dir)
    return normalized, plan
