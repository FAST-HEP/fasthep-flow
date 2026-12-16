from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from hepflow.api import compile_workflow_file
from hepflow.compiler.normalize import normalize_workflow
from hepflow.utils import write_yaml


def test_packed_env_worker_environment_spec_written_at_compile(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
) -> None:
    workflow = {
        **toy_workflow,
        "registry": {
            "backends": {"dask": {"impl": "hepflow.backends:Local"}},
        },
        "execution": {
            "backend": "dask",
            "strategy": "htcondor",
            "environment": {
                "type": "packed-env",
                "mode": "prefix",
            },
        },
    }
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)

    compile_workflow_file(workflow_path, outdir=tmp_path / "build")

    worker_env = yaml.safe_load(
        (tmp_path / "build" / "compile" / "worker_environment.json").read_text(
            encoding="utf-8"
        )
    )
    assert worker_env == {
        "type": "packed-env",
        "mode": "prefix",
        "source": "current",
    }


def test_packed_env_prefix_source_current_normalizes_explicitly(
    toy_workflow: dict[str, Any],
) -> None:
    workflow = {
        **toy_workflow,
        "execution": {
            "environment": {
                "type": "packed-env",
                "mode": "prefix",
                "source": "current",
            }
        },
    }

    normalized = normalize_workflow(workflow)

    assert normalized["execution"]["environment"] == {
        "type": "packed-env",
        "mode": "prefix",
        "source": "current",
    }


def test_shared_prefix_worker_environment_normalizes(
    toy_workflow: dict[str, Any],
) -> None:
    def environment(raw: dict[str, Any]) -> dict[str, Any]:
        workflow = {**toy_workflow, "execution": {"environment": raw}}
        return normalize_workflow(workflow)["execution"]["environment"]

    assert environment(
        {"type": "shared-prefix", "prefix": "/afs/x/.pixi/envs/dev"}
    ) == {
        "type": "shared-prefix",
        "mode": "shared",
        "prefix": "/afs/x/.pixi/envs/dev",
    }
    assert environment({"type": "shared-prefix"}) == {
        "type": "shared-prefix",
        "mode": "shared",
        "prefix": "current",
    }
    # Normalised output must be accepted again (backends re-read it).
    normalized = environment({"type": "shared-prefix", "prefix": "/afs/x/env"})
    assert environment(normalized) == normalized


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ({"type": "shared-prefix", "prefix": "relative/env"}, "absolute path"),
        ({"type": "shared-prefix", "prefix": ""}, "must be a string"),
        ({"type": "shared-prefix", "prefix": 3}, "must be a string"),
        ({"type": "shared-prefix", "mode": "prefix"}, "Unsupported"),
    ],
)
def test_shared_prefix_worker_environment_rejects_bad_input(
    toy_workflow: dict[str, Any],
    raw: dict[str, Any],
    message: str,
) -> None:
    workflow = {**toy_workflow, "execution": {"environment": raw}}

    with pytest.raises(ValueError, match=message):
        normalize_workflow(workflow)


def test_old_packed_pixi_type_names_packed_env(toy_workflow: dict[str, Any]) -> None:
    workflow = {
        **toy_workflow,
        "execution": {"environment": {"type": "packed-pixi"}},
    }

    with pytest.raises(ValueError, match="packed-env"):
        normalize_workflow(workflow)
