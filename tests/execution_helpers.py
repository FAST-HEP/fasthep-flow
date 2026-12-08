from __future__ import annotations

from typing import Any


def with_stage_execution(
    toy_workflow: dict[str, Any],
    execution: Any,
) -> dict[str, Any]:
    workflow = {
        **toy_workflow,
        "analysis": {
            **toy_workflow["analysis"],
            "stages": [dict(toy_workflow["analysis"]["stages"][0])],
        },
    }
    workflow["analysis"]["stages"][0]["execution"] = execution
    return workflow


def with_resources(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    return {
        **toy_workflow,
        "execution": {
            "backend": "local",
            "strategy": "default",
            "profiles": [],
            "resources": {
                "default": {"cpus": 1, "memory": "4GB", "disk": "10GB"},
                "gpu": {
                    "cpus": 4,
                    "memory": "16GB",
                    "disk": "20GB",
                    "gpus": 1,
                },
            },
            "pools": {},
            "config": {},
        },
    }
