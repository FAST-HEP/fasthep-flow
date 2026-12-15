from __future__ import annotations

import warnings
from types import MappingProxyType
from typing import Any

import networkx as nx

from hepflow.build_layout import BuildPaths
from hepflow.compiler.context import CompileContext
from hepflow.compiler.hook_bindings import hook_registry
from hepflow.compiler.hooks.model import (
    CompileHookContext,
    HookScope,
    ParamCompileHookContext,
)
from hepflow.compiler.hooks.runner import (
    run_node_compile_hooks,
    run_parameter_hook_chains_for_node,
    run_phase_hooks,
)
from hepflow.compiler.stream_flow import (
    DependencyContext,
    context_symbols_from_plan,
    expression_registry_symbol_names,
    input_stream_fields_by_context,
)
from hepflow.model.graph import get_graph_node
from hepflow.model.plan import ExecutionPlan
from hepflow.model.plan_applicability import active_plan_nodes_for_dataset
from hepflow.registry.defaults import (
    builtin_registry,
)
from hepflow.registry.node_specs import component_spec_for_node
from hepflow.runtime.hooks.loaders import load_hook


def run_compile_hooks(
    *,
    plan: ExecutionPlan,
    normalized: dict[str, Any] | None,
    build_paths: BuildPaths,
    when: str,
    artifacts: dict[str, Any] | None = None,
    records: list[dict[str, Any]] | None = None,
    scope: HookScope | None = None,
) -> dict[str, Any]:
    """Run the compile hooks bound to ``compile.<when>`` in ``plan.hooks``.

    When ``records`` is given, one record per hook that ran is appended to it. ``scope``
    limits the run to the bindings of that scope.
    """
    ctx = CompileHookContext(
        normalized=dict(normalized or {}),
        plan_context=dict(plan.context or {}),
        build_paths=build_paths,
        artifacts=dict(artifacts or {}),
    )
    return run_phase_hooks(
        plan=plan, context=ctx, when=when, records=records, scope=scope
    )


#: The artifact a compile hook produces when it counts the events of the files of a dataset.
DATASET_METADATA_ARTIFACT = "dataset_metadata"


def counting_hook_names(plan: ExecutionPlan) -> list[str]:
    """Kinds of the ``compile.after_datasets`` bindings that produce ``dataset_metadata``.

    Their result can fill event counts the dataset record lacks (per-dataset write-back), so
    a compile that needs counts waits for them.
    """
    registry = hook_registry(plan.registry)
    return [
        str(binding["kind"])
        for binding in plan.hooks
        if "compile.after_datasets" in binding["events"]
        and binding["scope"] == "dataset"
        and DATASET_METADATA_ARTIFACT
        in load_hook(registry, str(binding["kind"]))[1].provides_artifacts
    ]


def run_param_compile_hooks(
    plan: ExecutionPlan,
    *,
    registry_cfg: dict[str, Any] | None = None,
    warn: bool = True,
) -> None:
    registry = builtin_registry(registry_cfg or plan.registry or {})
    known_functions, known_constants = expression_registry_symbol_names(registry)
    context_symbols = context_symbols_from_plan(plan, registry)
    dep_ctx = DependencyContext(
        known_functions=known_functions,
        known_constants=known_constants,
        context_symbols=context_symbols,
    )
    active_contexts = _active_contexts(plan)
    input_fields_by_context = input_stream_fields_by_context(
        plan=plan,
        active_contexts=active_contexts,
        registry=registry,
        dep_ctx=dep_ctx,
    )

    compile_context = CompileContext.from_plan_context(plan.context)
    for node in plan.nodes:
        if node.role not in {"transform", "sink"}:
            continue
        spec = component_spec_for_node(node, registry)
        if spec is None:
            continue
        provenance_by_param = run_parameter_hook_chains_for_node(
            node=node,
            spec=spec,
            registry=registry,
            input_fields_by_context=input_fields_by_context,
            compile_context=compile_context,
        )
        for param_name, records in provenance_by_param.items():
            _record_param_hook_provenance(
                node_id=node.id,
                node_meta=node.meta,
                param_name=param_name,
                records=records,
                spec_name=spec.name,
                emit_warnings=warn,
            )
        _validate_final_params(
            node_id=node.id,
            node_meta=node.meta,
            spec_name=spec.name,
            params=node.params,
            schema=spec.params,
        )


def run_graph_node_hooks(
    graph: nx.DiGraph,
    *,
    registry_cfg: dict[str, Any] | None,
    compile_context: CompileContext | None,
) -> None:
    """Run the ``compile.node`` hooks the specs list on the nodes of a lowered graph.

    Nodes are visited producers first, so a hook sees the finished hooks of its producers in
    ``context.graph_nodes``. The records go to ``node.meta["node_hooks"]``.
    """
    registry = builtin_registry(registry_cfg or {})
    nodes = MappingProxyType({n: get_graph_node(graph, n) for n in graph.nodes})
    context = ParamCompileHookContext(
        workflow_dir=str(compile_context.entry_dir) if compile_context else None,
        project_root=str(compile_context.project_root) if compile_context else None,
        graph_nodes=nodes,
    )
    for node_id in nx.topological_sort(graph):
        node = nodes[node_id]
        spec = component_spec_for_node(node, registry)
        if spec is None or not spec.hooks:
            continue
        node.meta["node_hooks"] = run_node_compile_hooks(
            node=node, spec=spec, registry=registry, context=context
        )


def _active_contexts(
    plan: ExecutionPlan,
) -> list[tuple[str | None, dict[str, Any] | None, set[str]]]:
    if any(isinstance(node.meta.get("applies_to"), dict) for node in plan.nodes):
        return [
            (
                str(dataset_name),
                dict(dataset or {}),
                {
                    node.id
                    for node in active_plan_nodes_for_dataset(
                        plan,
                        dataset=dict(dataset or {}),
                    )
                },
            )
            for dataset_name, dataset in sorted(
                dict(plan.context.get("datasets") or {}).items()
            )
        ]
    return [(None, None, {node.id for node in plan.nodes})]


def _validate_final_params(
    *,
    node_id: str,
    node_meta: dict[str, Any],
    spec_name: str,
    params: dict[str, Any],
    schema: dict[str, Any],
) -> None:
    for param_name, param_schema in dict(schema or {}).items():
        if not isinstance(param_schema, dict):
            continue
        if param_schema.get("required") is True and param_name not in params:
            raise ValueError(
                f"{spec_name} node {node_id} parameter {param_name!r} is required"
            )
        if param_name not in params:
            continue
        value = params[param_name]
        if value is None and param_schema.get("required") is not True:
            continue
        expected_type = param_schema.get("type")
        if isinstance(expected_type, str) and expected_type:
            _validate_param_type(
                value,
                expected_type=expected_type,
                spec_name=spec_name,
                node_id=node_id,
                node_meta=node_meta,
                param_name=str(param_name),
            )
        allowed = param_schema.get("allowed")
        if isinstance(allowed, list) and value not in allowed:
            raise ValueError(
                f"{spec_name} node {node_id} parameter {param_name!r} must be "
                f"one of {allowed!r}, got {value!r}"
            )


def _validate_param_type(
    value: Any,
    *,
    expected_type: str,
    spec_name: str,
    node_id: str,
    node_meta: dict[str, Any],
    param_name: str,
) -> None:
    ok = True
    if expected_type == "mapping":
        ok = isinstance(value, dict)
    elif expected_type == "string":
        ok = isinstance(value, str)
    elif expected_type == "list[string]":
        ok = isinstance(value, list) and all(isinstance(item, str) for item in value)
    elif expected_type == "list[mapping]":
        ok = isinstance(value, list) and all(isinstance(item, dict) for item in value)
    if ok:
        return
    source = _param_source_suffix(node_meta=node_meta, param_name=param_name)
    raise ValueError(
        f"{spec_name} node {node_id} parameter {param_name!r} expected "
        f"{expected_type}{source}, got {type(value).__name__}"
    )


def _param_source_suffix(*, node_meta: dict[str, Any], param_name: str) -> str:
    records = dict(node_meta.get("param_hooks") or {}).get(param_name)
    if not isinstance(records, list):
        return ""
    for record in records:
        if not isinstance(record, dict):
            continue
        path = record.get("resolved_path")
        if isinstance(path, str) and path:
            return f" loaded from {path}"
    return ""


def _record_param_hook_provenance(
    *,
    node_id: str,
    node_meta: dict[str, Any],
    param_name: str,
    records: list[dict[str, Any]],
    spec_name: str,
    emit_warnings: bool,
) -> None:
    param_hooks = node_meta.setdefault("param_hooks", {})
    param_hooks[param_name] = [dict(record) for record in records]
    if not emit_warnings:
        return
    for record in records:
        unmatched = record.get("unmatched")
        if not isinstance(unmatched, list):
            continue
        for pattern in unmatched:
            warnings.warn(
                f"{spec_name} parameter {param_name!r} field_glob pattern "
                f"{pattern!r} matched no input stream fields for {node_id}",
                stacklevel=3,
            )
