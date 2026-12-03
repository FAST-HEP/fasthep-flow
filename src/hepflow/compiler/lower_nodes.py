from __future__ import annotations

from copy import deepcopy
from typing import Any

from hepflow.compiler.execution import normalize_stage_execution
from hepflow.compiler.hist_params import (
    canonicalize_hist_params,
    infer_render_axes_from_hist,
)
from hepflow.compiler.spec_resolver import SpecResolver
from hepflow.compiler.styles import (
    deep_merge,
    resolve_style_ref,
    resolve_style_tree,
)
from hepflow.model.graph import GraphNode
from hepflow.model.lifecycle import normalize_lifecycle_event


def make_source_node(
    *,
    source_name: str,
    source_cfg: dict[str, Any],
    datasets: list[dict[str, Any]],
    defaults: dict[str, Any],
) -> GraphNode:
    source_cfg = deepcopy(source_cfg)

    kind = source_cfg.pop("kind")
    source_cfg.pop("inspect", None)
    source_cfg.pop("implicit", None)
    stream_type = source_cfg.get("stream_type", "event_stream")

    return GraphNode(
        id=f"read.{source_name}",
        role="source",
        impl=kind,
        params={
            "datasets": deepcopy(datasets),
            "defaults": deepcopy(defaults),
            **source_cfg,
        },
        outputs={"stream": stream_type},
        meta={
            "source_name": source_name,
            "workflow_kind": kind,
        },
    )


def _stage_meta(
    stage: dict[str, Any], *, stage_id: str, head: dict[str, Any]
) -> dict[str, Any]:
    """Node meta of a stage: its id and ``head``, then its execution and applicability."""
    meta: dict[str, Any] = {"stage_id": stage_id, **head}
    execution = normalize_stage_execution(stage.get("execution"))
    if execution is not None:
        meta["execution"] = execution
    if "applies_to" in stage:
        meta["applies_to"] = deepcopy(stage["applies_to"])
    return meta


def make_stage_node(stage: dict[str, Any], *, specs: SpecResolver) -> GraphNode:
    stage = deepcopy(stage)

    stage_id = stage["id"]
    op = stage["op"]
    params = deepcopy(stage.get("params", {}))
    if op == "hep.hist":
        params = canonicalize_hist_params(params)

    return GraphNode(
        id=f"stage.{stage_id}",
        role="transform",
        impl=op,
        params=params,
        outputs=specs.stage_outputs(op),
        execution_scope=specs.stage_scope(op),
        meta=_stage_meta(stage, stage_id=stage_id, head={"workflow_op": op}),
    )


def make_sink_stage_node(stage: dict[str, Any], *, specs: SpecResolver) -> GraphNode:
    stage = deepcopy(stage)

    stage_id = str(stage["id"])
    op = str(stage["op"])
    params = deepcopy(stage.get("params", {}))
    params["when"] = normalize_lifecycle_event(
        stage.get("when", params.get("when", "partition"))
    )

    head: dict[str, Any] = {"workflow_op": op}
    if "_meta_workflow_kind" in stage:
        head = {"workflow_kind": stage["_meta_workflow_kind"]}
    if "_meta_output_layout" in stage:
        head["output_layout"] = stage["_meta_output_layout"]

    return GraphNode(
        id=str(stage.get("_graph_node_id") or f"stage.{stage_id}"),
        role="sink",
        impl=op,
        params=params,
        outputs=specs.sink_outputs(op),
        meta=_stage_meta(
            stage, stage_id=str(stage.get("_meta_stage_id") or stage_id), head=head
        ),
    )


def make_render_stage_node(
    *,
    node_id: str,
    stage: dict[str, Any],
    style_defs: dict[str, dict[str, Any]],
) -> GraphNode:
    stage = deepcopy(stage)
    stage_id = str(stage["id"])
    op = str(stage["op"])
    render_params = dict(stage.get("params") or {})

    raw_style = render_params.pop("style", {})
    spec = resolve_style_ref(raw_style, style_defs)
    spec = resolve_style_tree(spec, style_defs)
    if "op" not in spec:
        spec["op"] = op
    spec = deep_merge(spec, render_params)

    params: dict[str, Any] = {
        "spec": spec,
        "when": normalize_lifecycle_event(stage.get("when", "final")),
    }
    if "out" in stage:
        params["out"] = stage["out"]

    return GraphNode(
        id=node_id,
        role="sink",
        impl=op,
        params=params,
        outputs={"artifact": "artifact"},
        meta=_stage_meta(stage, stage_id=stage_id, head={"workflow_op": op}),
    )


def make_inspect_node(
    *,
    node_id: str,
    parent_kind: str,
    parent_name: str,
    inspect_cfg: dict[str, Any],
) -> GraphNode:
    inspect_cfg = deepcopy(inspect_cfg)

    kind = inspect_cfg.pop("kind")
    return GraphNode(
        id=node_id,
        role="observer",
        impl=kind,
        params=inspect_cfg,
        outputs={"report": "report"},
        meta={
            "parent_kind": parent_kind,
            "parent_name": parent_name,
            "workflow_kind": kind,
        },
    )


def write_sidecar_as_sink_stage(
    *,
    node_id: str,
    stage_id: str,
    write_cfg: dict[str, Any],
    output_defs: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    write_cfg = deepcopy(write_cfg)

    layout_name = write_cfg.pop("use", None)
    if layout_name is not None:
        if not isinstance(layout_name, str) or not layout_name.strip():
            raise ValueError(
                f"Writer on stage '{stage_id}' field 'use' must be a non-empty string"
            )
        if layout_name not in output_defs:
            raise ValueError(
                f"Writer on stage '{stage_id}' references unknown output layout "
                f"{layout_name!r}"
            )
        write_cfg = {
            **deepcopy(output_defs[layout_name]),
            **write_cfg,
        }

    kind = write_cfg.pop("kind")
    from_cfg = write_cfg.pop("from", None)
    when = write_cfg.pop("when", "partition")

    sink_stage: dict[str, Any] = {
        "id": node_id,
        "role": "sink",
        "op": kind,
        "params": write_cfg,
        "when": when,
        "_graph_node_id": node_id,
        "_meta_stage_id": stage_id,
        "_meta_workflow_kind": kind,
    }
    if layout_name is not None:
        sink_stage["_meta_output_layout"] = layout_name
    if from_cfg is not None:
        sink_stage["from"] = from_cfg
    return sink_stage


def make_render_node(
    *,
    node_id: str,
    stage_id: str,
    render_cfg: dict[str, Any],
    style_defs: dict[str, dict[str, Any]],
    attached_stage_impl: str | None = None,
    attached_stage_params: dict[str, Any] | None = None,
) -> GraphNode:
    render_cfg = deepcopy(render_cfg)

    if "style" not in render_cfg:
        raise ValueError(
            f"Render entry on stage '{stage_id}' is missing required field 'style'"
        )

    style_ref = render_cfg.pop("style")
    render_cfg.pop("from", None)
    render_cfg["when"] = normalize_lifecycle_event(render_cfg.get("when", "final"))

    resolved_style = resolve_style_ref(style_ref, style_defs)
    resolved_style = resolve_style_tree(resolved_style, style_defs)
    if attached_stage_impl == "hep.hist":
        resolved_style = infer_render_axes_from_hist(
            resolved_style,
            dict(attached_stage_params or {}),
        )

    render_op = resolved_style.get("op")
    if not isinstance(render_op, str) or not render_op.strip():
        raise ValueError(
            f"Resolved render style for stage '{stage_id}' is missing a valid 'op'"
        )

    return GraphNode(
        id=node_id,
        role="sink",
        impl=render_op,
        params={
            "spec": resolved_style,
            **render_cfg,
        },
        outputs={"artifact": "artifact"},
        meta={
            "stage_id": stage_id,
            "style_ref": style_ref,
            "workflow_op": render_op,
        },
    )
