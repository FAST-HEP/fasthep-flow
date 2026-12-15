from __future__ import annotations

import logging
from dataclasses import replace
from types import MappingProxyType
from typing import Any, cast

from hepflow.compiler.context import CompileContext
from hepflow.compiler.hook_bindings import hook_registry
from hepflow.compiler.hooks.model import (
    CompileHookContext,
    CompileHookResult,
    HookScope,
    ParamCompileHookContext,
)
from hepflow.model.component_spec import RuntimeComponentSpec
from hepflow.model.graph import GraphNode
from hepflow.model.plan import ExecutionNode, ExecutionPlan
from hepflow.runtime.hooks.bindings import MODE_RANK, handlers_for
from hepflow.runtime.hooks.loaders import (
    instantiate_hook,
    load_hook,
    validate_hook_params,
)

log = logging.getLogger(__name__)


def run_phase_hooks(
    *,
    plan: ExecutionPlan,
    context: CompileHookContext,
    when: str,
    records: list[dict[str, Any]] | None = None,
    scope: HookScope | None = None,
) -> dict[str, Any]:
    """Run the bindings of ``plan.hooks`` that answer ``compile.<when>``.

    ``modify`` runs before ``augment`` before ``observe``, declaration order within a mode.
    Returns the artifacts the hooks produced; ``records`` gets one record per hook that ran.
    """
    event = f"compile.{when}"
    registry = hook_registry(plan.registry)
    chosen = sorted(
        (
            (index, binding)
            for index, binding in enumerate(plan.hooks)
            if event in binding["events"]
            and (scope is None or binding["scope"] == scope)
        ),
        key=lambda pair: (MODE_RANK[pair[1]["mode"]], pair[0]),
    )
    out: dict[str, Any] = {}
    for _index, binding in chosen:
        record = _run_phase_binding(binding, registry, context, event, when, out)
        if records is not None:
            records.append(record)
    return out


def _run_phase_binding(
    binding: dict[str, Any],
    registry: dict[str, Any],
    context: CompileHookContext,
    event: str,
    when: str,
    out: dict[str, Any],
) -> dict[str, Any]:
    kind = str(binding["kind"])
    impl, _ = load_hook(registry, kind)
    hook = instantiate_hook(impl, dict(binding["params"]))
    view = _read_only(context) if binding["mode"] == "observe" else context
    record: dict[str, Any] = {
        "name": kind,
        "phase": when,
        "mode": binding["mode"],
        "params": dict(binding["params"]),
        "artifacts": [],
    }
    try:
        results = [handler(ctx=view) for handler in handlers_for(hook, {event})[event]]
    except Exception as exc:
        if binding["on_error"] == "warn":
            record["error"] = f"{type(exc).__name__}: {exc}"
            log.warning("Compile hook %r failed during %s: %s", kind, when, exc)
            return record
        ref = registry["hooks"][kind]["impl"]
        raise RuntimeError(
            f"Compile hook {kind!r} failed during {when!r} using {ref!r}: {exc}"
        ) from exc
    for result in results:
        _collect_artifacts(kind, when, result, context, out, record)
    return record


def _collect_artifacts(
    kind: str,
    when: str,
    result: Any,
    context: CompileHookContext,
    out: dict[str, Any],
    record: dict[str, Any],
) -> None:
    if result is None:
        return
    if not isinstance(result, dict):
        raise TypeError(
            f"Compile hook {kind!r} during {when!r} returned "
            f"{type(result).__name__}; expected a mapping of artifact names to data"
        )
    for artifact_name, artifact_data in result.items():
        if not isinstance(artifact_name, str) or not artifact_name.strip():
            raise ValueError(
                f"Compile hook {kind!r} returned invalid artifact name: "
                f"{artifact_name!r}"
            )
        name = artifact_name.strip()
        out[name] = artifact_data
        record["artifacts"].append(name)
        context.artifacts[name] = artifact_data


def _read_only(context: CompileHookContext) -> CompileHookContext:
    """A view of ``context`` an ``observe`` hook cannot change."""
    return replace(
        context,
        normalized=cast(Any, MappingProxyType(context.normalized)),
        plan_context=cast(Any, MappingProxyType(context.plan_context)),
        artifacts=cast(Any, MappingProxyType(context.artifacts)),
    )


def run_parameter_hook_chains_for_node(
    *,
    node: ExecutionNode,
    spec: RuntimeComponentSpec,
    registry: dict[str, Any],
    input_fields_by_context: dict[str | None, dict[str, list[str]]],
    compile_context: CompileContext | None = None,
) -> dict[str, list[dict[str, Any]]]:
    contexts = {
        context_name: fields_by_node.get(node.id, [])
        for context_name, fields_by_node in input_fields_by_context.items()
        if node.id in fields_by_node
    }
    if not contexts:
        return {}

    provenance_by_param: dict[str, list[dict[str, Any]]] = {}
    for param_name, schema in dict(spec.params or {}).items():
        if not isinstance(schema, dict):
            continue
        hooks = param_hook_chain(schema, param_name=param_name, spec_name=spec.name)
        if not hooks:
            continue
        original = node.params.get(param_name, schema.get("default"))
        if original in (None, False):
            continue

        context_outputs: dict[str | None, tuple[Any, list[dict[str, Any]]]] = {}
        for context_name, input_fields in contexts.items():
            value = original
            provenance: list[dict[str, Any]] = []
            context = ParamCompileHookContext(
                input_stream_fields=tuple(input_fields),
                workflow_dir=(
                    str(compile_context.entry_dir) if compile_context else None
                ),
                project_root=(
                    str(compile_context.project_root) if compile_context else None
                ),
            )
            for hook_options in hooks:
                result = run_single_parameter_hook(
                    value=value,
                    hook_options=hook_options,
                    context=context,
                    registry=registry,
                    param_name=param_name,
                    spec_name=spec.name,
                )
                value = result.value
                provenance.append(result.provenance)
            context_outputs[context_name] = (value, provenance)

        selected_value, selected_provenance = require_identical_param_hook_outputs(
            node=node,
            param_name=param_name,
            context_outputs=context_outputs,
        )
        node.params[param_name] = selected_value
        provenance_by_param[param_name] = selected_provenance
    return provenance_by_param


def param_hook_chain(
    schema: dict[str, Any],
    *,
    param_name: str,
    spec_name: str,
) -> list[dict[str, Any]]:
    raw_hooks = schema.get("hooks")
    if raw_hooks is None:
        return []
    if not isinstance(raw_hooks, list):
        raise TypeError(f"{spec_name} parameter {param_name!r} hooks must be a list")
    hooks: list[dict[str, Any]] = []
    for index, raw_hook in enumerate(raw_hooks):
        if not isinstance(raw_hook, dict):
            raise TypeError(
                f"{spec_name} parameter {param_name!r} hooks[{index}] must be a mapping"
            )
        name = raw_hook.get("name")
        if not isinstance(name, str) or not name.strip():
            raise ValueError(
                f"{spec_name} parameter {param_name!r} hooks[{index}] "
                "requires non-empty 'name'"
            )
        hook = dict(raw_hook)
        hooks.append(hook)
    return hooks


def run_single_parameter_hook(
    *,
    value: Any,
    hook_options: dict[str, Any],
    context: ParamCompileHookContext,
    registry: dict[str, Any],
    param_name: str,
    spec_name: str,
) -> CompileHookResult:
    hook_name = str(hook_options["name"])
    options = {
        k: v for k, v in hook_options.items() if k != "name" and not k.startswith("_")
    }
    impl, _ = load_hook(hook_registry(registry), hook_name)
    try:
        params = validate_hook_params(impl, hook_name, options)
    except ValueError as exc:
        raise ValueError(f"{spec_name} parameter {param_name!r}: {exc}") from exc
    hook = instantiate_hook(impl, params)
    try:
        result = handlers_for(hook, {"compile.param"})["compile.param"][0](
            value=value, context=context, param_name=param_name, spec_name=spec_name
        )
    except Exception as exc:
        raise RuntimeError(
            f"Parameter compile hook {hook_name!r} failed for "
            f"{spec_name} parameter {param_name!r}: {exc}"
        ) from exc
    if isinstance(result, CompileHookResult):
        return result
    raise TypeError(
        f"Parameter compile hook {hook_name!r} must return CompileHookResult"
    )


def run_node_compile_hooks(
    *,
    node: ExecutionNode | GraphNode,
    spec: RuntimeComponentSpec,
    registry: dict[str, Any],
    context: ParamCompileHookContext,
) -> list[dict[str, Any]]:
    """Run the ``compile.node`` hooks of ``spec`` on ``node``; return their provenance.

    A hook may change ``node.params``; what it returns (a mapping or ``None``) is recorded.
    """
    records: list[dict[str, Any]] = []
    for raw in spec.hooks:
        name = str(raw.get("name") or "")
        if not name:
            raise ValueError(f"{spec.name} hooks entries require a non-empty 'name'")
        impl, _ = load_hook(hook_registry(registry), name)
        options = {k: v for k, v in raw.items() if k != "name"}
        try:
            params = validate_hook_params(impl, name, options)
        except ValueError as exc:
            raise ValueError(f"{spec.name} node hook: {exc}") from exc
        hook = instantiate_hook(impl, params)
        handlers = handlers_for(hook, {"compile.node"}).get("compile.node") or []
        if not handlers:
            raise ValueError(f"Hook {name!r} has no compile.node method")
        for handler in handlers:
            try:
                provenance = handler(node=node, spec=spec, context=context)
            except Exception as exc:
                raise RuntimeError(
                    f"Node compile hook {name!r} failed for {node.id}: {exc}"
                ) from exc
            records.append({"hook": name, **dict(provenance or {})})
    return records


def require_identical_param_hook_outputs(
    *,
    node: ExecutionNode,
    param_name: str,
    context_outputs: dict[str | None, tuple[Any, list[dict[str, Any]]]],
) -> tuple[Any, list[dict[str, Any]]]:
    values = list(context_outputs.items())
    if not values:
        raise ValueError(
            f"No compile-hook contexts available for {node.id}.{param_name}"
        )
    base_context, (base_value, base_provenance) = values[0]
    for context_name, (value, _provenance) in values[1:]:
        if value != base_value:
            raise ValueError(
                f"Parameter compile hooks for {node.id} parameter {param_name!r} "
                "expanded differently across applicable contexts "
                f"{base_context!r} and {context_name!r}"
            )
    return base_value, base_provenance
