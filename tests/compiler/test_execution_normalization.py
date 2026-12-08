from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from tests.execution_helpers import with_resources, with_stage_execution

from hepflow.api import compile_workflow_file
from hepflow.compiler.normalize import normalize_workflow
from hepflow.utils import write_yaml


def test_missing_execution_block_gives_defaults(toy_workflow: dict[str, Any]) -> None:
    normalized = normalize_workflow(toy_workflow)

    assert normalized["execution"] == {
        "backend": "local",
        "strategy": "default",
        "partitioning": {},
        "profiles": [],
        "resources": {},
        "pools": {},
        "environment": {},
        "staging": {"mode": "shared"},
        "config": {},
        "file_access": [],
    }


def test_global_execution_normalization_preserves_metadata(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {
        **toy_workflow,
        "execution": {
            "backend": "dask",
            "strategy": "htcondor",
            "profiles": ["bristol_htcondor"],
            "resources": {
                "default": {
                    "cpus": 1,
                    "memory": "4GB",
                    "disk": "10GB",
                },
                "gpu": {
                    "cpus": 4,
                    "memory": "16GB",
                    "disk": "20GB",
                    "gpus": 1,
                },
            },
            "config": {
                "workers": 100,
                "walltime": "02:00:00",
                "queue": "workday",
            },
        },
    }

    normalized = normalize_workflow(workflow)

    assert normalized["execution"] == {
        **workflow["execution"],
        "partitioning": {},
        "environment": {},
        "staging": {"mode": "shared"},
        "pools": {
            "default": {
                "resources": "default",
                "workers": 100,
                "config": {},
            }
        },
        "file_access": [],
    }


@pytest.mark.parametrize(
    ("execution", "message"),
    [
        ([], "execution must be a mapping"),
        ({"backend": 1}, "execution.backend must be a string"),
        ({"strategy": 1}, "execution.strategy must be a string"),
        ({"profiles": ["ok", 1]}, "must be a non-empty string"),
        ({"resources": []}, "execution.resources must be a mapping"),
        ({"pools": []}, "execution.pools must be a mapping"),
        ({"resources": {"gpu": 1}}, "must be a mapping"),
        (
            {"resources": {"gpu": {1: "bad"}}},
            "keys must be non-empty strings",
        ),
        (
            {"resources": {"gpu": {"gpus": []}}},
            "execution.resources\\['gpu'\\].gpus must be an integer or string",
        ),
        (
            {
                "resources": {"default": {}},
                "pools": {"gpu": {"resources": "gpu"}},
            },
            "references missing resource class 'gpu'",
        ),
        (
            {
                "resources": {"default": {}},
                "pools": {"default": {"resources": "default", "workers": 0}},
            },
            "workers must be a positive integer",
        ),
        (
            {
                "resources": {"default": {}},
                "pools": {"default": {"resources": 1}},
            },
            "resources must be a string",
        ),
        (
            {
                "resources": {"default": {}},
                "pools": {"default": {"resources": "default", "config": []}},
            },
            "config must be a mapping",
        ),
        ({"config": []}, "execution.config must be a mapping"),
        ({"environment": []}, "execution.environment must be a mapping"),
        ({"staging": []}, "execution.staging must be a mapping"),
        ({"partitioning": []}, "execution.partitioning must be a mapping"),
        (
            {"partitioning": {"chunk_size": 0}},
            "execution.partitioning.chunk_size must be a positive integer",
        ),
        (
            {"staging": {"mode": "elsewhere"}},
            "execution.staging.mode must be 'shared' or 'transfer'",
        ),
        (
            {
                "environment": {
                    "type": "packed-pixi",
                    "mode": "prefix",
                    "environment": "default",
                }
            },
            "execution.environment.environment is ambiguous",
        ),
    ],
)
def test_invalid_global_execution_errors(
    toy_workflow: dict[str, Any],
    execution: Any,
    message: str,
) -> None:
    workflow = {**toy_workflow, "execution": execution}

    with pytest.raises(ValueError, match=message):
        normalize_workflow(workflow)


def test_stage_execution_prefer_fallback_modifiers_preserved(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = with_stage_execution(
        with_resources(toy_workflow),
        {
            "prefer": "gpu",
            "fallback": "default",
            "timeout": "10m",
            "modifiers": ["gpu.preload", "cuda.jit"],
        },
    )

    normalized = normalize_workflow(workflow)

    assert normalized["analysis"]["stages"][0]["execution"] == {
        "require": None,
        "prefer": "gpu",
        "fallback": "default",
        "timeout": "10m",
        "modifiers": [
            {"name": "gpu.preload", "params": {}},
            {"name": "cuda.jit", "params": {}},
        ],
    }


def test_stage_execution_expanded_modifiers_preserve_params_and_order(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = with_stage_execution(
        toy_workflow,
        {
            "modifiers": [
                {
                    "name": "gpu.preload",
                    "params": {"fields": ["Jet_Pt", "Jet_Eta"]},
                },
                {"name": "cuda.jit", "params": {"mode": "eager"}},
            ]
        },
    )

    normalized = normalize_workflow(workflow)

    assert normalized["analysis"]["stages"][0]["execution"]["modifiers"] == [
        {"name": "gpu.preload", "params": {"fields": ["Jet_Pt", "Jet_Eta"]}},
        {"name": "cuda.jit", "params": {"mode": "eager"}},
    ]


def test_stage_execution_require_preserved(toy_workflow: dict[str, Any]) -> None:
    workflow = with_stage_execution(with_resources(toy_workflow), {"require": "gpu"})

    normalized = normalize_workflow(workflow)

    assert normalized["analysis"]["stages"][0]["execution"] == {
        "require": "gpu",
        "prefer": None,
        "fallback": None,
        "timeout": None,
        "modifiers": [],
    }


def test_execution_resources_and_pools_normalize(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {
        **toy_workflow,
        "execution": {
            "resources": {
                "default": {"cpus": 1, "memory": "4GB"},
                "gpu": {"cpus": 4, "memory": "16GB", "gpus": 1},
            },
            "pools": {
                "default": {"resources": "default", "workers": 100},
                "gpu": {"resources": "gpu", "workers": "2"},
            },
        },
    }

    normalized = normalize_workflow(workflow)

    assert normalized["execution"]["pools"] == {
        "default": {"resources": "default", "workers": 100, "config": {}},
        "gpu": {"resources": "gpu", "workers": 2, "config": {}},
    }


def test_implicit_default_pool_from_config_workers(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {**toy_workflow, "execution": {"config": {"workers": 4}}}

    normalized = normalize_workflow(workflow)

    assert normalized["execution"]["resources"] == {"default": {}}
    assert normalized["execution"]["pools"] == {
        "default": {"resources": "default", "workers": 4, "config": {}}
    }


@pytest.mark.parametrize(
    ("execution", "message"),
    [
        ([], "stage execution must be a mapping"),
        (
            {"require": "gpu", "prefer": "default"},
            "stage execution cannot define both require and prefer",
        ),
        ({"modifiers": "gpu.preload"}, "stage execution.modifiers must be a list"),
        (
            {"modifiers": [1]},
            r"stage execution\.modifiers\[0\] must be a string or mapping",
        ),
        (
            {"modifiers": [{"params": {}}]},
            r"stage execution\.modifiers\[0\] mapping must define name",
        ),
        (
            {"modifiers": [{"name": 1}]},
            r"stage execution\.modifiers\[0\]\.name must be a non-empty string",
        ),
        (
            {"modifiers": [{"name": "gpu.preload", "params": []}]},
            r"stage execution\.modifiers\[0\]\.params must be a mapping",
        ),
        (
            {"modifiers": ["gpu.preload", {"name": "gpu.preload"}]},
            "stage execution.modifiers contains duplicate modifier 'gpu.preload'",
        ),
        ({"timeout": []}, "stage execution.timeout must be a string or integer"),
    ],
)
def test_invalid_stage_execution_errors(
    toy_workflow: dict[str, Any],
    execution: Any,
    message: str,
) -> None:
    workflow = with_stage_execution(toy_workflow, execution)

    with pytest.raises(ValueError, match=message):
        normalize_workflow(workflow)


def test_execution_metadata_propagates_to_plan(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
) -> None:
    workflow = with_stage_execution(
        {
            **toy_workflow,
            "registry": {
                "backends": {"dask": {"impl": "hepflow.backends:Local"}},
            },
            "execution": {
                "backend": "dask",
                "strategy": "htcondor",
                "profiles": ["bristol_htcondor"],
                "resources": {
                    "default": {"cpus": 1, "memory": "4GB"},
                    "gpu": {"cpus": 4, "memory": "16GB", "gpus": 1},
                },
                "pools": {
                    "default": {"resources": "default", "workers": 100},
                    "gpu": {"resources": "gpu", "workers": 2},
                },
                "config": {"workers": 100, "walltime": "02:00:00"},
            },
        },
        {"prefer": "gpu", "fallback": "default", "modifiers": ["gpu.preload"]},
    )
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)

    plan = compile_workflow_file(workflow_path, outdir=tmp_path / "build")
    plan_yaml = plan.to_dict()

    assert plan_yaml["execution"]["resources"] == workflow["execution"]["resources"]
    assert plan_yaml["execution"]["environment"] == {}
    assert plan_yaml["execution"]["pools"] == {
        "default": {"resources": "default", "workers": 100, "config": {}},
        "gpu": {"resources": "gpu", "workers": 2, "config": {}},
    }
    stage_node = next(
        node for node in plan_yaml["nodes"] if node["id"] == "stage.Scale"
    )
    assert stage_node["meta"]["execution"] == {
        "require": None,
        "prefer": "gpu",
        "fallback": "default",
        "timeout": None,
        "modifiers": [{"name": "gpu.preload", "params": {}}],
    }
