from __future__ import annotations

from pathlib import Path
from typing import Any

from hepflow.build_layout import artifact_root_from_context
from hepflow.model.io import ArtifactReference, OutputResult
from hepflow.model.products import OperationResult
from hepflow.runtime.artifacts import (
    deliver_artifacts,
    deliver_location,
    localise_artifacts,
    normalise_location,
    stat_artifacts,
    wrap_artifact_results,
)
from hepflow.runtime.partition_ref import PartitionRef


def store_node_outputs(
    node_id: str,
    outputs: dict[str, str],
    result: Any,
    value_store: dict[tuple[str, str], Any],
    *,
    ctx: dict[str, Any] | None = None,
    artifact_root: str | Path | None = None,
    sink: str | None = None,
) -> None:
    if isinstance(result, OperationResult):
        for output_name, product in result.products.items():
            if output_name in outputs:
                _localise_artifact_product(
                    product, outputs[output_name], ctx, node_id=node_id, sink=sink
                )
                value_store[(node_id, output_name)] = product
        return

    output_names = list(outputs.keys())
    if isinstance(result, dict) and set(result.keys()) == set(output_names):
        for output_name in output_names:
            value_store[(node_id, output_name)] = _normalize_single_output(
                result[output_name],
                node_id=node_id,
                output_name=output_name,
                product_kind=outputs[output_name],
                ctx=ctx,
                artifact_root=artifact_root,
                sink=sink,
            )
        return

    if len(output_names) == 1:
        output_name = output_names[0]
        value_store[(node_id, output_name)] = _normalize_single_output(
            result,
            node_id=node_id,
            output_name=output_name,
            product_kind=outputs[output_name],
            ctx=ctx,
            artifact_root=artifact_root,
            sink=sink,
        )
        return

    raise ValueError(
        f"Node {node_id!r} returned a single value for multiple outputs {output_names}; "
        "return a mapping keyed by output port name instead"
    )


def _normalize_single_output(
    result: Any,
    *,
    node_id: str,
    output_name: str,
    product_kind: str,
    ctx: dict[str, Any] | None,
    artifact_root: str | Path | None = None,
    sink: str | None = None,
) -> Any:
    if product_kind == "artifact" and isinstance(result, list | tuple):
        return _normalize_artifact_list(
            list(result),
            node_id=node_id,
            output_name=output_name,
            ctx=ctx,
            artifact_root=artifact_root,
            sink=sink,
        )
    normalised = _normalize_artifact_dict(
        result,
        node_id=node_id,
        output_name=output_name,
        product_kind=product_kind,
        ctx=ctx,
    )
    _localise_artifact_product(
        normalised,
        product_kind,
        ctx,
        node_id=node_id,
        sink=sink,
        artifact_root=artifact_root,
    )
    return normalised


def _normalize_artifact_list(
    items: list[Any],
    *,
    node_id: str,
    output_name: str,
    ctx: dict[str, Any] | None,
    artifact_root: str | Path | None,
    sink: str | None,
) -> Any:
    """One sink output that reported several files: tag, localise, check, then wrap."""
    converted = [
        _normalize_artifact_dict(
            item,
            node_id=node_id,
            output_name=output_name,
            product_kind="artifact",
            ctx=ctx,
        )
        for item in items
    ]
    references = [item for item in converted if isinstance(item, ArtifactReference)]
    if len(references) != len(converted):
        # Not a list of files (for example manifests of several datasets): keep it.
        _localise_artifact_product(
            converted,
            "artifact",
            ctx,
            node_id=node_id,
            sink=sink,
            artifact_root=artifact_root,
        )
        return converted
    where = PartitionRef.from_ctx(ctx)
    for reference in references:
        reference.producer_node = reference.producer_node or node_id
        reference.output_name = reference.output_name or output_name
        if reference.dataset_name is None:
            reference.dataset_name = where.dataset_name
        if reference.partition_id is None:
            reference.partition_id = where.id
        if reference.partition_index is None:
            reference.partition_index = where.index
    _localise_artifact_product(
        references,
        "artifact",
        ctx,
        node_id=node_id,
        sink=sink,
        artifact_root=artifact_root,
    )
    root = _location_of_root(artifact_root, ctx)
    return wrap_artifact_results(
        references,
        node_id=node_id,
        output_name=output_name,
        dataset_name=where.dataset_name,
        root=root,
    )


def _location_of_root(
    artifact_root: str | Path | None, ctx: dict[str, Any] | None
) -> str | None:
    outdir = (ctx or {}).get("outdir")
    if artifact_root is None or not outdir:
        return None
    location = normalise_location(str(artifact_root), str(outdir))
    base, destination = _delivery(ctx)
    if base is not None and destination is not None:
        return deliver_location(location, base=base, destination=destination)
    return location


def _delivery(ctx: dict[str, Any] | None) -> tuple[Path | None, str | None]:
    """A backend's run-level artifact base and the destination it delivers to, if any."""
    base = artifact_root_from_context(ctx)
    destination = (ctx or {}).get("output_destination")
    return base, (str(destination) if destination else None)


def _localise_artifact_product(
    value: Any,
    product_kind: str,
    ctx: dict[str, Any] | None,
    *,
    node_id: str = "",
    sink: str | None = None,
    artifact_root: str | Path | None = None,
) -> None:
    """Store artifact locations as Flow records them, in the producing process."""
    outdir = (ctx or {}).get("outdir")
    if product_kind != "artifact" or not outdir:
        return
    base, destination = _delivery(ctx)
    localise_artifacts(value, str(outdir), root=artifact_root)
    stat_artifacts(
        value,
        outdir=str(outdir),
        node_id=node_id,
        sink=sink or node_id,
        with_adler32=destination is not None,
    )
    if base is not None and destination is not None:
        deliver_artifacts(value, base=base, destination=destination)


def _normalize_artifact_dict(
    result: Any,
    *,
    node_id: str,
    output_name: str,
    product_kind: str,
    ctx: dict[str, Any] | None,
) -> Any:
    if (
        product_kind == "artifact"
        and isinstance(result, dict)
        and isinstance(result.get("path"), str)
    ):
        metadata = {key: value for key, value in result.items() if key != "path"}
        where = PartitionRef.from_ctx(ctx)
        return OutputResult(
            kind="artifact",
            path=str(result["path"]),
            metadata=metadata,
            producer_node=node_id,
            output_name=output_name,
            dataset_name=where.dataset_name,
            partition_id=where.id,
            partition_index=where.index,
        )
    return result


__all__ = ["store_node_outputs"]
