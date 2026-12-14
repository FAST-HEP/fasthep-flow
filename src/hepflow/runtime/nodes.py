from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from typing import Any

from hepflow.compiler.inactive_inputs import inactive_inputs_behavior_for_node
from hepflow.model.plan import (
    ExecutionNode,
    ExecutionPlan,
    resolve_plan_ref,
)
from hepflow.model.plan_applicability import (
    active_plan_nodes_for_context,
    node_applies_to_plan_dataset,
    resolve_active_input_ref,
)
from hepflow.runtime.handlers import (
    run_observer,
    run_sink,
    run_source,
    run_transform,
)
from hepflow.runtime.hooks.manager import HookDispatchError, HookManager
from hepflow.runtime.node_outputs import store_node_outputs
from hepflow.runtime.partition_ref import PartitionRef
from hepflow.runtime.products import product_bindings
from hepflow.runtime.provenance import (
    ProvenanceRecorder,
    ensure_runtime_provenance,
)

logger = logging.getLogger(__name__)


def _dispatch_node_error(
    *,
    hook_manager: HookManager,
    node: ExecutionNode,
    inputs: dict[str, Any],
    ctx: dict[str, Any],
    exc: BaseException,
) -> None:
    if not hook_manager.has_event("run.on_node_error"):
        logger.error(
            "Runtime error in node %s: %s: %s", node.id, type(exc).__name__, exc
        )
        return
    try:
        hook_manager.on_node_error(node=node, inputs=inputs, ctx=ctx, exc=exc)
    except HookDispatchError as hook_exc:
        logger.error("Error hook %s failed: %s", hook_exc.kind, hook_exc.cause)


NodeCall = Callable[[], tuple[Any, dict[str, Any]]]


@contextmanager
def error_dispatch(
    hook_manager: HookManager,
    node: ExecutionNode,
    inputs: dict[str, Any],
    ctx: dict[str, Any],
) -> Iterator[None]:
    """Tell the error hooks about a failure of ``node`` and let it propagate."""
    try:
        yield
    except Exception as exc:
        _dispatch_node_error(
            hook_manager=hook_manager,
            node=node,
            inputs=inputs,
            ctx=ctx,
            exc=exc,
        )
        raise


def run_node(
    node: ExecutionNode,
    *,
    hook_manager: HookManager,
    recorder: ProvenanceRecorder,
    ctx: dict[str, Any],
    inputs: dict[str, Any],
    input_products: dict[str, dict[str, Any]] | None,
    call: NodeCall,
    value_store: dict[tuple[str, str], Any],
    amend_outputs: bool = False,
) -> None:
    """Run one node: hooks around the operation, then store its outputs.

    ``call`` returns the operation's result and the extra keywords of
    ``store_node_outputs`` (a sink adds its artifact root). With ``amend_outputs``
    (a transform) ``after_node`` runs before the store, so a hook can amend the
    outputs that are stored.
    """
    with ExitStack() as stack:
        if input_products is not None:
            stack.enter_context(_input_products_context(ctx, input_products))
        stack.enter_context(hook_manager.around_node(node=node, inputs=inputs, ctx=ctx))
        hook_manager.before_node(node=node, inputs=inputs, ctx=ctx)
        with _operation_context(recorder, node=node, ctx=ctx):
            result, store_kwargs = call()

        def store() -> None:
            store_node_outputs(
                node.id, node.outputs, result, value_store, ctx=ctx, **store_kwargs
            )

        if not amend_outputs:
            store()
        hook_manager.after_node(node=node, inputs=inputs, outputs=result, ctx=ctx)
        if amend_outputs:
            store()


def role_call(
    node: ExecutionNode,
    *,
    plan: ExecutionPlan,
    registry_cfg: dict[str, Any],
    ctx: dict[str, Any],
    inputs: dict[str, Any],
    sink_ctx: dict[str, Any] | None = None,
) -> NodeCall:
    """The operation of ``node``, run by its role."""
    if node.role == "source":

        def call_source() -> tuple[Any, dict[str, Any]]:
            params = _resolve_source_params(node.params, plan=plan, plan_ctx=ctx)
            if PartitionRef.from_ctx(ctx).dataset_name in node.metadata_only_datasets:
                params["metadata_only"] = True
            result = run_source(
                source_name=node.impl,
                params=params,
                registry_cfg=registry_cfg,
                ctx=ctx,
            )
            return result, {}

        return call_source

    if node.role == "transform":

        def call_transform() -> tuple[Any, dict[str, Any]]:
            result = run_transform(
                transform_name=node.impl,
                inputs=inputs,
                params=node.params,
                registry_cfg=registry_cfg,
                ctx=ctx,
            )
            return result, {}

        return call_transform

    if node.role == "observer":

        def call_observer() -> tuple[Any, dict[str, Any]]:
            result = run_observer(
                observer_name=node.impl,
                target=_default_target(inputs),
                params=node.params,
                registry_cfg=registry_cfg,
                ctx=ctx,
            )
            return result, {}

        return call_observer

    if node.role == "sink":

        def call_sink() -> tuple[Any, dict[str, Any]]:
            result, artifact_root = run_sink(
                sink_name=node.impl,
                target=_sink_target(inputs),
                params=node.params,
                ctx=ctx if sink_ctx is None else sink_ctx,
                meta=_node_meta(node),
                registry_cfg=registry_cfg,
            )
            return result, {"artifact_root": artifact_root, "sink": node.impl}

        return call_sink

    raise ValueError(f"Unknown plan node role: {node.role!r}")


@contextmanager
def _operation_context(
    recorder: ProvenanceRecorder,
    *,
    node: ExecutionNode,
    ctx: dict[str, Any],
) -> Iterator[None]:
    partition = ctx.get("partition")
    if not isinstance(partition, dict):
        partition = None
    had_node_id = "node_id" in ctx
    previous_node_id = ctx.get("node_id")
    ctx["node_id"] = node.id
    try:
        with recorder.operation_context(
            node_id=node.id,
            impl=node.impl,
            role=node.role,
            dataset=str(ctx["dataset_name"]) if ctx.get("dataset_name") else None,
            partition=partition,
        ):
            yield
    finally:
        if had_node_id:
            ctx["node_id"] = previous_node_id
        else:
            ctx.pop("node_id", None)


_SINK_TIMINGS = ("partition_end", "dataset_end", "run_end")


def validated_sink_when(node: ExecutionNode) -> str:
    when = node.sink_when
    if when not in _SINK_TIMINGS:
        raise ValueError(
            f"Unsupported sink execution timing for node {node.id!r}: {when!r}"
        )
    return when


def execute_sinks(
    plan: ExecutionPlan,
    *,
    when: str,
    value_store: dict[tuple[str, str], Any],
    ctx: dict[str, Any],
    sink_ctx: dict[str, Any] | None,
    hook_manager: HookManager,
) -> None:
    """Run the sinks that are due ``when`` (``dataset_end`` or ``run_end``)."""
    registry_cfg = plan.registry
    recorder = ensure_runtime_provenance(ctx)

    for node in active_plan_nodes_for_context(plan, ctx=ctx):
        if node.role != "sink":
            continue
        if validated_sink_when(node) != when:
            continue

        inputs = collect_inputs(node, value_store, plan=plan, ctx=ctx)
        input_products = collect_input_products(node, plan=plan, ctx=ctx)
        with error_dispatch(hook_manager, node, inputs, ctx):
            run_node(
                node,
                hook_manager=hook_manager,
                recorder=recorder,
                ctx=ctx,
                inputs=inputs,
                input_products=input_products,
                call=role_call(
                    node,
                    plan=plan,
                    registry_cfg=registry_cfg,
                    ctx=ctx,
                    inputs=inputs,
                    sink_ctx=sink_ctx,
                ),
                value_store=value_store,
            )


def _resolve_source_params(
    params: dict[str, Any],
    *,
    plan: ExecutionPlan,
    plan_ctx: dict[str, Any] | None,
) -> dict[str, Any]:
    resolved = dict(params)
    branches_by_dataset = resolved.pop("branches_by_dataset", None)
    ref = resolved.pop("datasets_ref", None)
    if isinstance(branches_by_dataset, dict):
        dataset_name = None
        if isinstance(plan_ctx, dict):
            dataset_name = plan_ctx.get("dataset_name")
        if dataset_name is not None:
            dataset_branches = branches_by_dataset.get(str(dataset_name))
            if dataset_branches is not None:
                existing = {
                    str(branch) for branch in list(resolved.get("branches") or [])
                }
                resolved["branches"] = sorted(
                    existing | {str(branch) for branch in list(dataset_branches)}
                )
    if ref is None:
        return resolved

    resolved["datasets"] = resolve_plan_ref(str(ref), plan)
    return resolved


def collect_inputs(
    node: ExecutionNode,
    value_store: dict[tuple[str, str], Any],
    *,
    plan: ExecutionPlan | None = None,
    ctx: dict[str, Any] | None = None,
) -> dict[str, Any]:
    inputs: dict[str, Any] = {}
    input_refs = node.inputs
    omit_inactive_inputs = (
        plan is not None and inactive_inputs_behavior_for_node(plan, node) == "omit"
    )
    event_stream_input_count = (
        _event_stream_input_count(plan, node) if plan is not None else 0
    )
    for ref in input_refs:
        if ref.input_name == "dependency":
            continue
        active_ref = ref
        if plan is not None and ctx is not None:
            dataset = ctx.get("dataset")
            upstream = plan.node_index.get(ref.node_id)
            if upstream is not None and not node_applies_to_plan_dataset(
                upstream,
                dataset=dataset if isinstance(dataset, dict) else None,
            ):
                if omit_inactive_inputs:
                    continue
                if event_stream_input_count > 1:
                    raise KeyError(
                        f"Node {node.id!r} has inactive required input "
                        f"{ref.node_id!r}; declare input.inactive_inputs: omit "
                        "to allow contextual omission"
                    )
        if (
            (ref.node_id, ref.output_name) not in value_store
            and plan is not None
            and ctx is not None
        ):
            dataset = ctx.get("dataset")
            active_ref = resolve_active_input_ref(
                plan,
                ref,
                dataset=dataset if isinstance(dataset, dict) else None,
            )
        key = (active_ref.node_id, active_ref.output_name)
        if key not in value_store:
            raise KeyError(
                f"Missing planned input value: {active_ref.node_id}.{active_ref.output_name}"
            )
        if ref.input_name in inputs:
            raise ValueError(f"Duplicate bound input name: {ref.input_name!r}")
        inputs[ref.input_name] = value_store[key]
    return inputs


def collect_input_products(
    node: ExecutionNode,
    *,
    plan: ExecutionPlan | None,
    ctx: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    bindings = product_bindings(ctx)
    products: dict[str, dict[str, Any]] = {}
    input_refs = node.inputs
    omit_inactive_inputs = (
        plan is not None and inactive_inputs_behavior_for_node(plan, node) == "omit"
    )
    event_stream_input_count = (
        _event_stream_input_count(plan, node) if plan is not None else 0
    )
    for ref in input_refs:
        if ref.input_name == "dependency":
            continue
        active_ref = ref
        if plan is not None:
            dataset = ctx.get("dataset")
            dataset_dict = dataset if isinstance(dataset, dict) else None
            upstream = plan.node_index.get(ref.node_id)
            if upstream is not None and not node_applies_to_plan_dataset(
                upstream,
                dataset=dataset_dict,
            ):
                if omit_inactive_inputs:
                    continue
                if event_stream_input_count > 1:
                    raise KeyError(
                        f"Node {node.id!r} has inactive required input "
                        f"{ref.node_id!r}; declare input.inactive_inputs: omit "
                        "to allow contextual omission"
                    )
            try:
                active_ref = resolve_active_input_ref(
                    plan,
                    ref,
                    dataset=dataset_dict,
                )
            except (KeyError, ValueError):
                # The input may have been supplied directly through initial_values.
                # In that case, no producer/product metadata is available.
                continue
        binding = bindings.get((active_ref.node_id, active_ref.output_name))
        if binding is not None:
            products[ref.input_name] = binding.to_input_product()
    return products


def _event_stream_input_count(plan: ExecutionPlan, node: ExecutionNode) -> int:
    count = 0
    for ref in node.inputs:
        if ref.input_name == "dependency":
            continue
        upstream = plan.node_index.get(ref.node_id)
        if upstream is None:
            continue
        if upstream.outputs.get(ref.output_name) == "event_stream":
            count += 1
    return count


@contextmanager
def _input_products_context(
    ctx: dict[str, Any],
    input_products: dict[str, dict[str, Any]],
) -> Iterator[None]:
    sentinel = object()
    previous = ctx.get("input_products", sentinel)
    ctx["input_products"] = input_products
    try:
        yield
    finally:
        if previous is sentinel:
            ctx.pop("input_products", None)
        else:
            ctx["input_products"] = previous


def _node_meta(node: ExecutionNode) -> dict[str, Any]:
    return {**dict(node.meta or {}), "node_id": node.id}


def _sink_target(inputs: dict[str, Any]) -> Any:
    if len(inputs) > 1:
        return inputs
    return _default_target(inputs)


def _default_target(inputs: dict[str, Any]) -> Any:
    if "target" in inputs:
        return inputs["target"]
    if "stream" in inputs:
        return inputs["stream"]
    if len(inputs) == 1:
        return next(iter(inputs.values()))
    raise ValueError(
        f"Could not infer default target from inputs: {sorted(inputs.keys())}"
    )
