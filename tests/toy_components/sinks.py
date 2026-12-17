from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from hepflow.model.io import OutputResult

TOY_WRITE_SPEC = {
    "name": "toy.write",
    "kind": "sink",
    "input": {"name": "target", "required": True},
    "params": {
        "path": {"required": True},
        "keep": {"required": False, "default": None},
    },
    "result": {"artifact": "artifact"},
    "requires": {
        "symbols": [
            {
                "from": "params.keep",
                "kind": "field_list",
            }
        ]
    },
}


def run_toy_write(
    *,
    target: Any,
    path: str,
    ctx: dict[str, Any] | None = None,
    **params: Any,
) -> dict[str, str]:
    output_path = Path(path)
    if not output_path.is_absolute():
        output_path = Path((ctx or {}).get("outdir") or ".") / output_path
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(target, sort_keys=True), encoding="utf-8")
    return {"path": str(output_path)}


TOY_WRITE_COUNTED_SPEC = {
    "name": "toy.write_counted",
    "kind": "sink",
    "input": {"name": "target", "required": True},
    "params": {
        "path": {"required": True},
        "keep": {"required": False, "default": None},
        "tree": {"required": False, "default": "events"},
        "shared_counters": {"required": False, "default": False},
    },
    "result": {"artifact": "artifact"},
    "provides": {
        "generated_fields": [
            {"template": "n{field}"},
            {"template": "n{collection}", "when": {"params.shared_counters": True}},
        ]
    },
}


TOY_WRITE_PATH_SPEC = {
    "name": "toy.write_path",
    "kind": "sink",
    "input": {"name": "target", "required": True},
    "params": {"path": {"required": True}},
    "result": {"artifact": "artifact"},
}


def run_toy_write_path(*, target: Any, path: str) -> dict[str, str]:
    """Write exactly at ``path`` and return it as given, like render's plot sinks."""
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(target, sort_keys=True), encoding="utf-8")
    return {"path": str(output_path)}


TOY_WRITE_MANIFEST_SPEC = {
    "name": "toy.write_manifest",
    "kind": "sink",
    "input": {"name": "target", "required": True},
    "params": {
        "path": {"required": True},
    },
    "result": {"artifact": "artifact"},
}


def run_toy_write_manifest(
    *,
    target: Any,
    path: str,
    ctx: dict[str, Any] | None = None,
    meta: dict[str, Any] | None = None,
) -> OutputResult:
    """Like a carpenter writer: returns a cwd-relative path and its own writer manifest."""
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(b"0123456789")
    partition = dict((ctx or {}).get("partition") or {})
    dataset = partition.get("dataset") or "toy"
    outdir = Path(str((ctx or {}).get("outdir") or "."))
    try:
        recorded = output_path.resolve().relative_to(outdir.resolve()).as_posix()
        path_type = "relative_to_outdir"
    except ValueError:
        recorded = output_path.resolve().as_posix()
        path_type = "absolute"
    node_id = str((meta or {}).get("node_id") or "")
    manifest = {
        "kind": "toy_file",
        "name": str((meta or {}).get("writer_name") or Path(path).stem),
        "node_id": node_id,
        "input_node": "",
        "tree": "Events",
        "format": "toy",
        "path": recorded,
        "path_type": path_type,
        "dataset": dataset,
        "partition": 0,
        "attempt": 0,
        "entries": 1,
        "size_bytes": 10,
    }
    return OutputResult(
        kind="artifact",
        path=str(output_path),
        producer_node=node_id,
        output_name="artifact",
        dataset_name=dataset,
        partition_id=partition.get("id"),
        partition_index=0,
        metadata={"writer_manifest": manifest},
    )


TOY_CAPTURE_REGISTRY_SPEC = {
    "name": "toy.capture_registry",
    "kind": "sink",
    "input": {"name": "target", "required": True},
    "params": {},
    "result": {"artifact": "artifact"},
}

TOY_CAPTURE_PRODUCTS_SPEC = {
    "name": "toy.capture_products",
    "kind": "sink",
    "input": {"name": "target", "required": True},
    "params": {},
    "result": {"artifact": "artifact"},
}

TOY_COMPARISON_SINK_SPEC = {
    "name": "hep.render.comparison",
    "kind": "sink",
    "input": {
        "inactive_inputs": "omit",
    },
    "params": {},
    "result": {"artifact": "artifact"},
}


def run_toy_capture_registry(
    *,
    target: Any,
    ctx: dict[str, Any] | None = None,
) -> dict[str, Any]:
    runtime_registry = (ctx or {}).get("runtime_registry")
    plan = dict((ctx or {}).get("plan") or {})
    return {
        "target": target,
        "plan_has_registry": "registry" in plan,
        "product_handlers": sorted(getattr(runtime_registry, "product_handlers", {})),
    }


def run_toy_capture_products(
    *,
    target: Any,
    ctx: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "target": target,
        "input_products": dict((ctx or {}).get("input_products") or {}),
    }


TOY_REPORT_SPEC = {
    "name": "toy.report",
    "kind": "sink",
    "params": {
        "source": {"required": True},
        "template": {"required": False},
        "outputs": {"required": True},
    },
    "result": {"artifact": "artifact"},
}


def run_toy_report(
    *,
    report_context: dict[str, Any],
    source: str,
    outputs: list[dict[str, str]],
    template: str | None = None,
    ctx: dict[str, Any] | None = None,
) -> list[dict[str, str]]:
    del template, ctx
    written: list[dict[str, str]] = []
    for output in outputs:
        output_path = Path(output["path"])
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            json.dumps(
                {
                    "source": source,
                    "run_id": report_context["run"]["id"],
                    "artifacts": [item["path"] for item in report_context["artifacts"]],
                },
                sort_keys=True,
            ),
            encoding="utf-8",
        )
        written.append({"path": str(output_path), "format": output["format"]})
    return written
