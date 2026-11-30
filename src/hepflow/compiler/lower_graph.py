from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from dataclasses import dataclass, field
from typing import Any

import networkx as nx

from hepflow.compiler.execution import normalize_stage_execution
from hepflow.compiler.spec_resolver import SpecResolver
from hepflow.compiler.styles import (
    collect_styles,
    deep_merge,
    resolve_style_ref,
    resolve_style_tree,
)
from hepflow.model.graph import GraphNode, add_graph_edge, add_graph_node, new_graph
from hepflow.model.lifecycle import normalize_lifecycle_event


def lower_workflow_to_graph(workflow: dict[str, Any]) -> nx.DiGraph:
    """
    Lower a workflow document into an explicit directed graph.

    Current scope:
      - sources -> reader nodes
      - source inspect -> observer nodes
      - analysis stages -> transform nodes
      - stage inspect -> observer nodes
      - stage write -> sink nodes
      - stage render -> sink nodes

    Current default chaining:
      - first stage consumes the first declared source
      - later stages consume the previous stage's stream output
      - attached inspect/write/render target the node they are attached to
    """
    data_block = dict(workflow.get("data", {}))
    sources = dict(workflow.get("sources", {}))
    stages = list(workflow.get("analysis", {}).get("stages", []))
    if not sources and not stages:
        raise ValueError("No sources or analysis stages declared in workflow document")

    joins = dict(workflow.get("joins", {}))
    registry = dict(workflow.get("registry") or {})
    lowering = _Lowering(
        workflow=workflow,
        specs=SpecResolver(
            transforms=registry.get("transforms"), sinks=registry.get("sinks")
        ),
        style_defs=collect_styles(workflow),
        output_defs=dict(workflow.get("outputs") or {}),
    )
    if not joins and not any(_needs_stream(stage, lowering.specs) for stage in stages):
        # A source injected by default is only wanted by a workflow that reads events.
        named = {ref for stage in stages for ref in _stage_input_names(stage)}
        sources = {
            name: cfg
            for name, cfg in sources.items()
            if name in named or not (isinstance(cfg, dict) and cfg.get("implicit"))
        }

    lowering.add_sources(
        sources,
        datasets=list(data_block.get("datasets", [])),
        defaults=dict(data_block.get("defaults", {})),
    )
    lowering.add_joins(joins)
    for stage in stages:
        lowering.add_stage(stage)

    graph = lowering.graph
    _add_needs_edges(
        graph=graph,
        pending_edges=lowering.pending_needs_edges,
        stage_nodes=lowering.stage_nodes,
    )
    _attach_top_level_observers(
        graph=graph,
        observer_cfgs=list(workflow.get("observers") or []),
    )
    if not nx.is_directed_acyclic_graph(graph):
        raise ValueError("Lowered graph contains a cycle")
    return graph


@dataclass
class _Lowering:
    """The graph and the name tables filled while a workflow is lowered."""

    workflow: dict[str, Any]
    specs: SpecResolver
    style_defs: dict[str, dict[str, Any]]
    output_defs: dict[str, Any]
    graph: nx.DiGraph = field(default_factory=new_graph)
    # stream name (a source or a join) -> the node that produces it
    stream_effective_nodes: dict[str, str] = field(default_factory=dict)
    stage_nodes: dict[str, str] = field(default_factory=dict)
    # (needed stage, downstream node, downstream stage, input name)
    pending_needs_edges: list[tuple[str, str, str, str]] = field(default_factory=list)
    previous_stage_stream_source: str | None = None

    def add_sources(
        self,
        sources: dict[str, Any],
        *,
        datasets: list[Any],
        defaults: dict[str, Any],
    ) -> None:
        graph = self.graph
        for source_name, source_cfg_raw in sources.items():
            source_cfg = dict(source_cfg_raw)
            branches = _branches_for_stream(self.workflow, source_name)
            if branches:
                source_cfg["branches"] = branches

            source_node = _make_source_node(
                source_name=source_name,
                source_cfg=source_cfg,
                datasets=datasets,
                defaults=defaults,
            )
            add_graph_node(graph, source_node)
            self.stream_effective_nodes[source_name] = source_node.id

            for idx, inspect_cfg in enumerate(_as_list(source_cfg.get("inspect"))):
                inspect_node = _make_inspect_node(
                    node_id=f"inspect.{source_name}.{idx}",
                    parent_kind="source",
                    parent_name=source_name,
                    inspect_cfg=inspect_cfg,
                )
                add_graph_node(graph, inspect_node)
                add_graph_edge(
                    graph,
                    source_node.id,
                    inspect_node.id,
                    output="stream",
                    input_name="target",
                )
        self._insert_projections(sources.keys())

    def add_joins(self, joins: dict[str, Any]) -> None:
        graph = self.graph
        for join_name, join_cfg in joins.items():
            inputs_cfg = join_cfg["inputs"]
            join_node = GraphNode(
                id=f"join.{join_name}",
                role="transform",
                impl="hep.zip_join",
                params={
                    "inputs": [
                        {"name": inp["source"], "prefix": inp["prefix"]}
                        for inp in inputs_cfg
                    ],
                    "on_mismatch": join_cfg["on_mismatch"],
                },
                outputs={"stream": "event_stream"},
                execution_scope="partition",
                meta={"join_name": join_name},
            )
            add_graph_node(graph, join_node)
            for inp in inputs_cfg:
                add_graph_edge(
                    graph,
                    self.stream_effective_nodes[inp["source"]],
                    join_node.id,
                    output="stream",
                    input_name=inp["source"],
                )
            self.stream_effective_nodes[join_name] = join_node.id
        self._insert_projections(joins.keys())

    def _insert_projections(self, stream_ids: Iterable[str]) -> None:
        _insert_projection_nodes(
            graph=self.graph,
            workflow=self.workflow,
            stream_effective_nodes=self.stream_effective_nodes,
            stream_ids=stream_ids,
        )

    def add_stage(self, stage: dict[str, Any]) -> None:
        stage_id = stage["id"]
        op = stage["op"]
        role = str(stage.get("role") or "transform")
        if role == "source":
            raise ValueError(
                f"Stage '{stage_id}' declares role 'source', but first-class "
                "source nodes are not supported yet"
            )
        if role not in {"transform", "sink"}:
            raise ValueError(f"Stage '{stage_id}' declares unsupported role {role!r}")

        if role == "transform" and str(op).startswith("hep.render."):
            self._add_render_stages(stage)
            return

        if role == "sink":
            stage_node = _make_sink_stage_node(stage, specs=self.specs)
        else:
            stage_node = _make_stage_node(stage, specs=self.specs)
        add_graph_node(self.graph, stage_node)
        self.stage_nodes[stage_id] = stage_node.id

        needs = [str(needed) for needed in list(stage.get("needs") or [])]
        for needed_stage_id in needs:
            self.pending_needs_edges.append(
                (needed_stage_id, stage_node.id, stage_id, "dependency")
            )
        self._bind_input(stage, stage_node, role=role, needs=needs)
        if role == "sink":
            return

        if "stream" in stage_node.outputs:
            self.previous_stage_stream_source = stage_node.id
        self._attach_blocks(stage, stage_node)

    def _add_render_stages(self, stage: dict[str, Any]) -> None:
        for render_stage in _expand_render_variation_stages(stage):
            render_node = _lower_render_stage(
                graph=self.graph,
                stage=render_stage,
                style_defs=self.style_defs,
                stage_nodes=self.stage_nodes,
                stream_effective_nodes=self.stream_effective_nodes,
            )
            self.stage_nodes[str(render_stage["id"])] = render_node.id
            for needed_stage_id in list(render_stage.get("needs") or []):
                self.pending_needs_edges.append(
                    (
                        str(needed_stage_id),
                        render_node.id,
                        str(render_stage["id"]),
                        "dependency",
                    )
                )

    def _bind_input(
        self,
        stage: dict[str, Any],
        stage_node: GraphNode,
        *,
        role: str,
        needs: list[str],
    ) -> None:
        """Connect the stage to what it reads: explicit ``from``, its ``needs``, or the previous stream."""
        graph = self.graph
        stage_id = stage["id"]
        op = stage["op"]
        explicit_from = stage.get("from", stage.get("in"))
        if isinstance(explicit_from, list):
            if (
                not explicit_from
                and not needs
                and role == "transform"
                and self.specs.stage_needs_stream(op)
            ):
                raise ValueError(_needs_stream_message(stage_id, op, "has no input"))
            for item in explicit_from:
                if not isinstance(item, dict):
                    raise TypeError(
                        f"Stage '{stage_id}' input entries must be mappings, "
                        f"got {type(item).__name__}"
                    )
                if "node" not in item:
                    raise ValueError(
                        f"Stage '{stage_id}' input is missing required 'node'"
                    )
                add_graph_edge(
                    graph,
                    self._resolve_reference(str(item["node"])),
                    stage_node.id,
                    output=str(item.get("port", "stream")),
                    input_name=_default_input_name(role=role, item=item),
                )
        elif explicit_from is not None:
            add_graph_edge(
                graph,
                self._resolve_reference(str(explicit_from)),
                stage_node.id,
                output="stream",
                input_name="target" if role == "sink" else "stream",
            )
        elif "needs" in stage:
            self._bind_needs_only(stage, stage_node, role=role, needs=needs)
        else:
            self._bind_previous_stream(stage, stage_node, role=role)

    def _resolve_reference(self, reference: str) -> str:
        return _resolve_stage_input_reference(
            reference=reference,
            stage_nodes=self.stage_nodes,
            stream_effective_nodes=self.stream_effective_nodes,
        )

    def _bind_needs_only(
        self,
        stage: dict[str, Any],
        stage_node: GraphNode,
        *,
        role: str,
        needs: list[str],
    ) -> None:
        stage_id = stage["id"]
        if role == "sink":
            if not needs:
                raise ValueError(
                    f"Sink stage '{stage_id}' requires 'needs' or explicit "
                    "'from' to bind its target input"
                )
            add_graph_edge(
                self.graph,
                _resolve_implicit_sink_target(
                    graph=self.graph,
                    stage_id=stage_id,
                    needs=needs,
                    stage_nodes=self.stage_nodes,
                ),
                stage_node.id,
                output="stream",
                input_name="target",
            )
        elif len(needs) == 1:
            # The single need is also the stream input: replace its dependency edge.
            self.pending_needs_edges[-1] = (needs[0], stage_node.id, stage_id, "stream")

    def _bind_previous_stream(
        self, stage: dict[str, Any], stage_node: GraphNode, *, role: str
    ) -> None:
        stage_id = stage["id"]
        if role == "sink":
            raise ValueError(
                f"Sink stage '{stage_id}' requires 'needs' or explicit 'from' "
                "to bind its target input"
            )
        if (
            self.previous_stage_stream_source is None
            and not self.stream_effective_nodes
        ):
            if self.specs.stage_needs_stream(stage["op"]):
                raise ValueError(
                    _needs_stream_message(stage_id, stage["op"], "follows no stream")
                )
            return  # A stage that reads no stream needs no input edge.
        if self.previous_stage_stream_source is None:
            self.previous_stage_stream_source = _resolve_initial_stage_stream(
                workflow=self.workflow,
                stream_effective_nodes=self.stream_effective_nodes,
            )
        add_graph_edge(
            self.graph,
            self.previous_stage_stream_source,
            stage_node.id,
            output="stream",
            input_name="stream",
        )

    def _attach_blocks(self, stage: dict[str, Any], stage_node: GraphNode) -> None:
        """Add the stage's ``inspect``, ``write`` and ``render`` blocks as nodes on it."""
        graph = self.graph
        stage_id = stage["id"]
        for idx, inspect_cfg in enumerate(_as_list(stage.get("inspect"))):
            inspect_node = _make_inspect_node(
                node_id=f"inspect.{stage_id}.{idx}",
                parent_kind="stage",
                parent_name=stage_id,
                inspect_cfg=inspect_cfg,
            )
            _inherit_applicability(inspect_node, stage_node)
            add_graph_node(graph, inspect_node)
            add_graph_edge(
                graph,
                stage_node.id,
                inspect_node.id,
                output=_default_attachment_output(stage_node.outputs),
                input_name="target",
            )

        for idx, write_cfg in enumerate(_as_list(stage.get("write"))):
            write_stage = _write_sidecar_as_sink_stage(
                node_id=f"write.{stage_id}.{idx}",
                stage_id=stage_id,
                write_cfg=write_cfg,
                output_defs=self.output_defs,
            )
            write_node = _make_sink_stage_node(write_stage, specs=self.specs)
            if "applies_to" not in write_stage:
                _inherit_applicability(write_node, stage_node)
            add_graph_node(graph, write_node)

            upstream_node_id, output_name = _resolve_attachment_source(
                write_cfg=write_cfg,
                current_stage_id=stage_id,
                stage_nodes=self.stage_nodes,
                current_outputs=stage_node.outputs,
            )
            write_node.meta["input_node"] = upstream_node_id
            add_graph_edge(
                graph,
                upstream_node_id,
                write_node.id,
                output=output_name,
                input_name="target",
            )

        for idx, render_cfg in enumerate(_normalize_render(stage.get("render"))):
            render_node = _make_render_node(
                node_id=f"render.{stage_id}.{idx}",
                stage_id=stage_id,
                render_cfg=render_cfg,
                style_defs=self.style_defs,
                attached_stage_impl=stage_node.impl,
                attached_stage_params=stage_node.params,
            )
            _inherit_applicability(render_node, stage_node)
            add_graph_node(graph, render_node)

            upstream_node_id, output_name = _resolve_attachment_source(
                write_cfg=render_cfg,
                current_stage_id=stage_id,
                stage_nodes=self.stage_nodes,
                current_outputs=stage_node.outputs,
                prefer_product=True,
            )
            add_graph_edge(
                graph,
                upstream_node_id,
                render_node.id,
                output=output_name,
                input_name="target",
            )


def _add_needs_edges(
    *,
    graph: nx.DiGraph,
    pending_edges: list[tuple[str, str, str, str]],
    stage_nodes: dict[str, str],
) -> None:
    for needed_stage_id, downstream_node_id, stage_id, input_name in pending_edges:
        if needed_stage_id not in stage_nodes:
            raise ValueError(
                f"Stage '{stage_id}' needs unknown stage id '{needed_stage_id}'"
            )
        add_graph_edge(
            graph,
            stage_nodes[needed_stage_id],
            downstream_node_id,
            output="stream",
            input_name=input_name,
        )


def _make_source_node(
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


def _make_stage_node(stage: dict[str, Any], *, specs: SpecResolver) -> GraphNode:
    stage = deepcopy(stage)

    stage_id = stage["id"]
    op = stage["op"]
    params = deepcopy(stage.get("params", {}))
    if op == "hep.hist":
        params = _canonicalize_hist_params(params)

    return GraphNode(
        id=f"stage.{stage_id}",
        role="transform",
        impl=op,
        params=params,
        outputs=specs.stage_outputs(op),
        execution_scope=specs.stage_scope(op),
        meta=_stage_meta(stage, stage_id=stage_id, head={"workflow_op": op}),
    )


def _make_sink_stage_node(stage: dict[str, Any], *, specs: SpecResolver) -> GraphNode:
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


def _lower_render_stage(
    *,
    graph: nx.DiGraph,
    stage: dict[str, Any],
    style_defs: dict[str, dict[str, Any]],
    stage_nodes: dict[str, str],
    stream_effective_nodes: dict[str, str],
) -> GraphNode:
    stage_id = str(stage["id"])
    render_node = _make_render_stage_node(
        node_id=f"render.{stage_id}.0",
        stage=stage,
        style_defs=style_defs,
    )
    add_graph_node(graph, render_node)

    from_items = stage.get("from", stage.get("in"))
    if not isinstance(from_items, list):
        raise TypeError(
            f"Render stage '{stage_id}' field 'from' must be a list of input mappings"
        )

    for item in from_items:
        if not isinstance(item, dict):
            raise TypeError(
                f"Render stage '{stage_id}' input entries must be mappings, "
                f"got {type(item).__name__}"
            )
        if "node" not in item:
            raise ValueError(
                f"Render stage '{stage_id}' input is missing required 'node'"
            )

        upstream = _resolve_stage_input_reference(
            reference=str(item["node"]),
            stage_nodes=stage_nodes,
            stream_effective_nodes=stream_effective_nodes,
        )
        add_graph_edge(
            graph,
            upstream,
            render_node.id,
            output=str(item.get("port", "hist")),
            input_name=str(item.get("as", "target")),
        )

    return render_node


def _expand_render_variation_stages(stage: dict[str, Any]) -> list[dict[str, Any]]:
    variations = stage.get("variations")
    if variations is None:
        return [stage]
    if not isinstance(variations, dict):
        raise TypeError("render variations must be a mapping")

    values = variations.get("values")
    if not isinstance(values, list) or not values:
        raise ValueError("render variations.values must be a non-empty list")

    expanded: list[dict[str, Any]] = []
    for raw_value in values:
        value = str(raw_value)
        item = deepcopy(stage)
        item.pop("variations", None)
        item["id"] = f"{stage['id']}_{value}"
        if "out" in item:
            item["out"] = str(item["out"]).replace("{variation}", value)

        params = dict(item.get("params") or {})
        comparison = dict(params.get("comparison") or {})
        comparison["variation_axis"] = str(variations.get("axis") or "variation")
        comparison["variation"] = value
        comparison["variation_reference"] = str(
            variations.get("reference") or "nominal"
        )
        params["comparison"] = comparison
        item["params"] = params

        from_items = item.get("from", item.get("in"))
        if isinstance(from_items, str):
            item["from"] = [{"node": from_items, "port": "hist", "as": "hist"}]
        elif isinstance(from_items, list):
            item["from"] = [
                {
                    **dict(input_item),
                    "as": dict(input_item).get("as", "hist"),
                }
                for input_item in from_items
            ]
        else:
            raise TypeError(
                f"Render stage '{stage['id']}' with variations requires a "
                "string or list 'from' input"
            )
        expanded.append(item)
    return expanded


def _make_render_stage_node(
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


def _inherit_applicability(node: GraphNode, parent: GraphNode) -> None:
    applicability = parent.meta.get("applies_to")
    if applicability is not None and "applies_to" not in node.meta:
        node.meta["applies_to"] = deepcopy(applicability)


def _expand_hist_dataset_axis(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    dataset_axis = params.pop("dataset_axis", None)
    axes = list(params.get("axes") or [])

    if dataset_axis is True:
        axes = [
            {
                "name": "dataset",
                "type": "category",
                "source": "dataset_name",
                "bins": None,
            },
            *axes,
        ]
    elif isinstance(dataset_axis, dict):
        axes = [dataset_axis, *axes]
    elif dataset_axis in (None, False):
        pass
    else:
        raise TypeError("dataset_axis must be true, false, null, or an axis mapping")

    params["axes"] = axes
    return params


def _expand_hist_variation_axis(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    variations = params.get("variations")
    if variations is None:
        return params
    if not isinstance(variations, dict):
        raise TypeError("hist variations must be a mapping")

    axis_name = str(variations.get("axis") or "variation")
    axes = list(params.get("axes") or [])
    if axis_name not in {
        str(axis.get("name")) for axis in axes if isinstance(axis, dict)
    }:
        weights = variations.get("weights")
        bins = None
        if isinstance(weights, dict):
            bins = [str(key) for key in weights]
        axes = [
            *axes,
            {
                "name": axis_name,
                "type": "category",
                "source": "__variation__",
                "bins": bins,
            },
        ]
    params["axes"] = axes
    return params


def _canonicalize_hist_params(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    params = _expand_hist_dataset_axis(params)
    params = _expand_hist_variation_axis(params)

    weight_expr = params.get("weight_expr")
    if weight_expr is not None or params.get("variations") is not None:
        if "storage" not in params:
            params["storage"] = "weighted"
    elif "storage" not in params:
        params["storage"] = "count"

    return params


def _insert_projection_nodes(
    *,
    graph: nx.DiGraph,
    workflow: dict[str, Any],
    stream_effective_nodes: dict[str, str],
    stream_ids,
) -> None:
    for stream_id in stream_ids:
        aliases = _aliases_for_stream(workflow, str(stream_id))
        if not aliases:
            continue
        if stream_id not in stream_effective_nodes:
            raise ValueError(f"fields reference unknown stream '{stream_id}'")

        project_node = GraphNode(
            id=f"project.{stream_id}",
            role="transform",
            impl="hep.project_fields",
            params={
                "stream_id": str(stream_id),
                "aliases": aliases,
            },
            outputs={"stream": "event_stream"},
            execution_scope="partition",
            meta={
                "stream_id": str(stream_id),
                "inserted_by": "lower_graph",
            },
        )
        add_graph_node(graph, project_node)
        add_graph_edge(
            graph,
            stream_effective_nodes[str(stream_id)],
            project_node.id,
            output="stream",
            input_name="stream",
        )
        stream_effective_nodes[str(stream_id)] = project_node.id


def _needs_stream(stage: dict[str, Any], specs: SpecResolver) -> bool:
    """Whether ``stage`` is a transform that reads an event stream."""
    op = str(stage.get("op"))
    if str(stage.get("role") or "transform") != "transform" or op.startswith(
        "hep.render."
    ):
        return False
    return specs.stage_needs_stream(op)


def _stage_input_names(stage: dict[str, Any]) -> list[str]:
    """Names a stage takes its input from through ``from`` or ``in``."""
    explicit = stage.get("from", stage.get("in"))
    if isinstance(explicit, list):
        return [
            str(item["node"])
            for item in explicit
            if isinstance(item, dict) and "node" in item
        ]
    return [] if explicit is None else [str(explicit)]


def _needs_stream_message(stage_id: str, op: str, why: str) -> str:
    return (
        f"Stage '{stage_id}' (op {op!r}) needs an event stream but {why}. Declare a "
        "source under 'sources:', or take the stream from an earlier stage with 'from:'."
    )


def _resolve_initial_stage_stream(
    *,
    workflow: dict[str, Any],
    stream_effective_nodes: dict[str, str],
) -> str:
    primary_stream = workflow.get("primary_stream")
    if primary_stream is not None:
        try:
            return stream_effective_nodes[str(primary_stream)]
        except KeyError as exc:
            raise ValueError(
                f"primary_stream references unknown stream '{primary_stream}'"
            ) from exc

    if len(stream_effective_nodes) == 1:
        return next(iter(stream_effective_nodes.values()))

    raise ValueError(
        "Multiple input streams available; set primary_stream or define a join."
    )


def _resolve_stage_input_reference(
    *,
    reference: str,
    stage_nodes: dict[str, str],
    stream_effective_nodes: dict[str, str],
) -> str:
    if reference in stage_nodes:
        return stage_nodes[reference]
    if reference in stream_effective_nodes:
        return stream_effective_nodes[reference]
    raise ValueError(f"Unknown stage input reference '{reference}'")


def _attach_top_level_observers(
    *,
    graph: nx.DiGraph,
    observer_cfgs: list[dict[str, Any]],
) -> None:
    for observer_index, observer in enumerate(observer_cfgs):
        kind = str(observer["kind"])
        at_list = list(observer.get("at") or [])

        for target_node_id in at_list:
            if target_node_id not in graph.nodes:
                raise ValueError(
                    f"Top-level observer {kind!r} references unknown node '{target_node_id}'"
                )

            target_payload = graph.nodes[target_node_id]["payload"]
            output_name = _default_attachment_output(target_payload.outputs)
            safe_kind = _safe_graph_observer_name(kind)
            safe_target = _safe_graph_observer_name(target_node_id)
            observer_node_id = f"observe.{safe_kind}.{observer_index}.{safe_target}"

            params = {
                key: value
                for key, value in dict(observer).items()
                if key not in {"kind", "at"}
            }
            params["node_id"] = str(target_node_id)

            observer_node = GraphNode(
                id=observer_node_id,
                role="observer",
                impl=kind,
                params=params,
                outputs={"report": "report"},
                meta={
                    "observed_node": str(target_node_id),
                    "inserted_by": "lower_graph",
                },
            )
            add_graph_node(graph, observer_node)
            add_graph_edge(
                graph,
                str(target_node_id),
                observer_node_id,
                output=output_name,
                input_name="target",
            )


def _safe_graph_observer_name(value: str) -> str:
    return str(value).replace(".", "_").replace("/", "_")


def _infer_render_axes_from_hist(
    render_spec: dict[str, Any],
    hist_params: dict[str, Any],
) -> dict[str, Any]:
    spec = deepcopy(render_spec)
    axes = dict(spec.get("axes") or {})
    hist_axes = list(hist_params.get("axes") or [])

    plot_axes = [
        ax
        for ax in hist_axes
        if ax.get("source") != "dataset_name" and ax.get("name") != "dataset"
    ]

    if plot_axes and "x" not in axes:
        axes["x"] = _render_axis_from_hist_axis(plot_axes[0])

    if len(plot_axes) >= 2 and "y" not in axes:
        axes["y"] = _render_axis_from_hist_axis(plot_axes[1])
    elif "y" not in axes:
        axes["y"] = {"name": "events", "label": "Events"}

    if len(plot_axes) >= 2 and "z" not in axes:
        axes["z"] = {"name": "events", "label": "Events"}

    spec["axes"] = axes
    return spec


def _render_axis_from_hist_axis(axis: dict[str, Any]) -> dict[str, Any]:
    out = {
        "name": axis["name"],
        "label": axis.get("label") or axis["name"],
    }
    bins = axis.get("bins")
    if isinstance(bins, dict) and "low" in bins and "high" in bins:
        out["limits"] = [bins["low"], bins["high"]]
    return out


def _make_inspect_node(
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


def _write_sidecar_as_sink_stage(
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


def _make_render_node(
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
        resolved_style = _infer_render_axes_from_hist(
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


def _resolve_attachment_source(
    *,
    write_cfg: dict[str, Any],
    current_stage_id: str,
    stage_nodes: dict[str, str],
    current_outputs: dict[str, str],
    prefer_product: bool = False,
) -> tuple[str, str]:
    explicit_from = write_cfg.get("from")
    if explicit_from is not None:
        return stage_nodes[explicit_from], "stream"

    if prefer_product:
        return stage_nodes[current_stage_id], _default_product_output(current_outputs)
    return stage_nodes[current_stage_id], _default_attachment_output(current_outputs)


def _default_input_name(*, role: str, item: dict[str, Any]) -> str:
    if "as" in item:
        return str(item["as"])
    if role == "sink":
        return "target"
    return str(item.get("port", "stream"))


def _resolve_implicit_sink_target(
    *,
    graph: nx.DiGraph,
    stage_id: str,
    needs: list[str],
    stage_nodes: dict[str, str],
) -> str:
    candidates: list[str] = []
    for needed_stage_id in needs:
        upstream_node_id = stage_nodes.get(needed_stage_id)
        if upstream_node_id is None:
            continue
        upstream_node = graph.nodes[upstream_node_id]["payload"]
        if "stream" in upstream_node.outputs:
            candidates.append(upstream_node_id)

    if not candidates:
        raise ValueError(
            f"Sink stage '{stage_id}' could not bind implicit target input: "
            "none of its needs provide a primary stream"
        )
    if len(candidates) > 1:
        raise ValueError(
            f"Sink stage '{stage_id}' could not bind implicit target input: "
            f"multiple needed stages provide a primary stream ({', '.join(candidates)}); "
            "use explicit 'from'"
        )
    return candidates[0]


def _default_attachment_output(outputs: dict[str, str]) -> str:
    if "stream" in outputs:
        return "stream"
    if "hist" in outputs:
        return "hist"

    try:
        return next(iter(outputs))
    except StopIteration as exc:
        raise ValueError("Node has no outputs to attach to") from exc


def _default_product_output(outputs: dict[str, str]) -> str:
    if "hist" in outputs:
        return "hist"
    if "cutflow" in outputs:
        return "cutflow"
    return _default_attachment_output(outputs)


def _as_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def _normalize_render(render: Any) -> list[dict[str, Any]]:
    if render is not None and not isinstance(render, list | dict):
        raise TypeError(f"Unsupported render block type: {type(render)!r}")
    return [dict(item) for item in _as_list(render)]


def _aliases_for_stream(workflow: dict[str, Any], stream_id: str) -> dict[str, str]:
    fields = dict(workflow.get("fields", {}) or {})
    aliases: dict[str, str] = {}

    for alias, spec in fields.items():
        if not isinstance(spec, dict):
            continue
        if spec.get("stream") != stream_id:
            continue

        branch = spec.get("branch")
        if isinstance(branch, str) and branch:
            aliases[str(alias)] = branch

    return aliases


def _branches_for_stream(workflow: dict[str, Any], stream_id: str) -> list[str]:
    """The distinct branches the fields of a stream name, in declaration order."""
    return list(dict.fromkeys(_aliases_for_stream(workflow, stream_id).values()))
