from __future__ import annotations

import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

from hepflow.build_layout import BuildPaths, output_variation_from_context
from hepflow.model.plan import ExecutionNode, ExecutionPlan
from hepflow.registry.loaders import runtime_registry_from_config
from hepflow.registry.runtime import RuntimeRegistry
from hepflow.utils import accepts_keyword, read_json, write_json_atomic


def materialize_final_products(
    plan: ExecutionPlan,
    *,
    value_store: dict[tuple[str, str], Any],
    outdir: str | Path,
    runtime_registry: RuntimeRegistry | None = None,
) -> list[dict[str, Any]]:
    runtime_registry = runtime_registry or runtime_registry_from_config(plan.registry)
    build_paths = BuildPaths(
        root=Path(outdir),
        variation=output_variation_from_context(plan.context),
    )

    items: list[dict[str, Any]] = []
    for node in plan.nodes:
        for output_name, product_kind in node.outputs.items():
            key = (node.id, output_name)
            if key not in value_store:
                continue
            handler = runtime_registry.product_handlers.get(product_kind)
            if handler is None or handler.materialize is None:
                continue

            result = _call_materialize(
                handler.materialize,
                value_store[key],
                node=node,
                output_name=output_name,
                outdir=outdir,
                build_paths=build_paths,
            )
            value_store[key] = result.get("value", value_store[key])
            items.extend(
                _materialized_items(
                    result.get("items"),
                    node=node,
                    output_name=output_name,
                    product_kind=product_kind,
                )
            )

    return items


def _call_materialize(
    materialize: Any,
    value: Any,
    *,
    node: ExecutionNode,
    output_name: str,
    outdir: str | Path,
    build_paths: BuildPaths,
) -> Any:
    kwargs: dict[str, Any] = {
        "node": node,
        "output_name": output_name,
        "outdir": outdir,
    }
    if accepts_keyword(materialize, "build_paths"):
        kwargs["build_paths"] = build_paths
    return materialize(value, **kwargs)


def materialize_product(
    node: ExecutionNode,
    *,
    outdir: str | Path,
    build_paths: BuildPaths | None,
    family: str,
    suffix: str,
    write: Callable[[Path], object],
) -> dict[str, str]:
    """Write one product below ``artifacts/<family>`` and list it in the family manifest.

    The recipe of a ``materialize`` handler: ``write(path)`` writes the artifact
    ``<product id>.<suffix>``; the returned item (``id``, ``path`` relative to the build root,
    ``producer``) replaces any entry of the same id in ``artifacts/<family>/manifest.json``,
    whose list is keyed by ``family`` and sorted by id.
    """
    paths = build_paths or BuildPaths(root=Path(outdir))
    family_dir = paths.artifact_dir(family)
    family_dir.mkdir(parents=True, exist_ok=True)
    item_id = product_id(node)
    product_path = paths.artifact(family, f"{item_id}.{suffix}")
    write(product_path)
    item = {
        "id": item_id,
        "path": paths.relative_to_root(product_path).as_posix(),
        "producer": node.id,
    }
    _update_family_manifest(family_dir / "manifest.json", family, item)
    return item


def _update_family_manifest(path: Path, key: str, item: dict[str, str]) -> None:
    manifest = read_json(path) if path.is_file() else {}
    items = [
        entry
        for entry in manifest.get(key, [])
        if isinstance(entry, dict) and entry.get("id") != item["id"]
    ]
    manifest[key] = sorted([*items, item], key=lambda entry: str(entry["id"]))
    write_json_atomic(manifest, path, sort_keys=True)


def product_id(node: ExecutionNode) -> str:
    return _product_id(node.id, node.meta)


def _product_id(node_id: str, meta: dict[str, Any]) -> str:
    stage_id = meta.get("stage_id")
    if isinstance(stage_id, str) and stage_id:
        return _safe_filename(stage_id)
    return _safe_filename(node_id.removeprefix("stage."))


def _safe_filename(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", value).strip("._")
    return cleaned or "product"


def _materialized_items(
    value: Any,
    *,
    node: ExecutionNode,
    output_name: str,
    product_kind: str,
) -> list[dict[str, Any]]:
    if isinstance(value, list):
        return [
            _materialized_item(item, node, output_name, product_kind)
            for item in value
            if _is_manifest_item(item)
        ]
    if _is_manifest_item(value):
        return [_materialized_item(value, node, output_name, product_kind)]
    return []


def _materialized_item(
    item: dict[str, Any],
    node: ExecutionNode,
    output_name: str,
    product_kind: str,
) -> dict[str, Any]:
    return {
        **dict(item),
        "node_id": node.id,
        "output_name": output_name,
        "product_kind": product_kind,
    }


def _is_manifest_item(value: Any) -> bool:
    return (
        isinstance(value, dict)
        and isinstance(value.get("id"), str)
        and isinstance(value.get("path"), str)
        and isinstance(value.get("producer"), str)
    )
