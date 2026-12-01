from __future__ import annotations

from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from typing import Any

from hepflow.model.lifecycle import WHEN_ALIASES
from hepflow.registry.defaults import (
    default_runtime_registry_config,
    merge_registry_config,
)
from hepflow.registry.loaders import load_object, load_runtime_entry
from hepflow.registry.refs import is_object_ref
from hepflow.runtime.hooks.loaders import (
    hook_spec_events,
    load_hook_impl,
    load_hook_spec,
)

NODE_EVENTS = {"before_node", "around_node", "after_node", "on_node_error"}


@dataclass(slots=True)
class HookBinding:
    """One hook (or execution modifier) with the events it answers to."""

    hook: Any
    events: set[str]
    spec: dict[str, Any]
    source: str = "execution_hook"
    order: int = 100
    calls: int = 0

    @property
    def kind(self) -> str:
        return str(self.spec.get("kind") or type(self.hook).__name__)

    @property
    def error_source(self) -> str:
        return str(self.spec.get("source") or self.source)

    def answers(self, event: str) -> bool:
        return not self.events or event in self.events


class HookDispatchError(RuntimeError):
    def __init__(
        self,
        *,
        kind: str,
        event: str,
        cause: BaseException,
        source: str = "execution_hook",
        node_id: str | None = None,
    ) -> None:
        self.kind = kind
        self.event = event
        self.cause = cause
        self.source = source
        self.node_id = node_id
        node_text = f" for node {node_id}" if node_id else ""
        super().__init__(
            f"Error {source} {kind!r} failed during {event}{node_text}: {cause}"
        )


class HookManager:
    """
    Execution lifecycle plugin dispatcher.

    Author-facing execution hooks and execution modifiers are distinct concepts,
    but internally they share the same ordered node lifecycle. Lifecycle plugins
    receive mutable runtime objects. Observer-style hooks should treat
    inputs/outputs/ctx as read-only; execution modifiers may intentionally mutate
    inputs, outputs, or ctx as part of their documented contract.
    """

    def __init__(
        self,
        hooks: list[tuple[Any, set[str]]] | None = None,
        *,
        registry_cfg: dict[str, Any] | None = None,
    ) -> None:
        self.hooks: list[HookBinding] = []
        self.registry_cfg = dict(registry_cfg or {})
        self._node_modifier_bindings: dict[str, list[HookBinding]] = {}
        for hook, events in list(hooks or []):
            self.hooks.append(_global_binding(hook, events))

    @classmethod
    def from_plan(cls, plan) -> HookManager:
        registry_cfg = merge_registry_config(
            default_runtime_registry_config(),
            plan.registry or {},
        )
        manager = cls(registry_cfg=registry_cfg)
        for hook_cfg in list(getattr(plan, "execution_hooks", []) or []):
            if not isinstance(hook_cfg, dict):
                continue
            kind = str(hook_cfg.get("kind") or "")
            if not kind:
                continue
            hook_spec = load_hook_spec(registry_cfg, kind)
            configured_events = {
                _normalize_hook_event(event)
                for event in list(hook_cfg.get("events") or [])
            }
            supported_events = {
                _normalize_hook_event(event) for event in hook_spec_events(hook_spec)
            }
            if not configured_events:
                configured_events = supported_events
            unsupported = configured_events - supported_events
            if unsupported:
                event = sorted(unsupported)[0]
                raise ValueError(f"Hook {kind} does not support event {event}")

            impl = load_hook_impl(registry_cfg, kind)
            params = _hook_params(hook_cfg)
            hook = impl(**params) if isinstance(impl, type) else impl
            manager.hooks.append(
                _global_binding(
                    hook,
                    configured_events,
                    spec={
                        "source": "execution_hook",
                        "scope": "global",
                        **dict(hook_cfg),
                        "events": sorted(configured_events),
                    },
                )
            )
        return manager

    def _dispatch(
        self,
        event: str,
        *,
        reverse: bool = False,
        node: Any = None,
        **kwargs: Any,
    ) -> None:
        bindings = self._bindings_for_event(event, node=node)
        if reverse:
            bindings = list(reversed(bindings))
        call_kwargs = {"node": node, **kwargs} if node is not None else kwargs
        for binding in bindings:
            method = getattr(binding.hook, event, None)
            if binding.answers(event) and method is not None:
                binding.calls += 1
                with _dispatch_errors(binding, event, node):
                    _apply_binding_params(binding, call_kwargs)
                    method(**call_kwargs)

    def has_event(self, event: str, *, node: Any = None) -> bool:
        return any(
            binding.answers(event) and getattr(binding.hook, event, None) is not None
            for binding in self._bindings_for_event(event, node=node)
        )

    @contextmanager
    def around_node(
        self, *, node, inputs: dict[str, Any], ctx: dict[str, Any]
    ) -> Iterator[None]:
        with ExitStack() as stack:
            for binding in self._bindings_for_event("around_node", node=node):
                method = getattr(binding.hook, "around_node", None)
                if not binding.answers("around_node") or method is None:
                    continue
                binding.calls += 1
                with _dispatch_errors(binding, "around_node", node):
                    _apply_binding_params(
                        binding, {"node": node, "inputs": inputs, "ctx": ctx}
                    )
                    stack.enter_context(method(node=node, inputs=inputs, ctx=ctx))
            yield

    def partition_start(self, *, partition, ctx: dict[str, Any]) -> None:
        self._dispatch("partition_start", partition=partition, ctx=ctx)

    def before_node(self, *, node, inputs: dict[str, Any], ctx: dict[str, Any]) -> None:
        self._dispatch("before_node", node=node, inputs=inputs, ctx=ctx)

    def after_node(
        self,
        *,
        node,
        inputs: dict[str, Any],
        outputs: Any,
        ctx: dict[str, Any],
    ) -> None:
        self._dispatch(
            "after_node",
            reverse=True,
            node=node,
            inputs=inputs,
            outputs=outputs,
            ctx=ctx,
        )

    def on_node_error(
        self,
        *,
        node,
        inputs: dict[str, Any],
        ctx: dict[str, Any],
        exc: BaseException,
    ) -> None:
        self._dispatch(
            "on_node_error",
            reverse=True,
            node=node,
            inputs=inputs,
            ctx=ctx,
            exc=exc,
        )

    def partition_end(self, *, partition, ctx: dict[str, Any], value_store) -> None:
        self._dispatch(
            "partition_end",
            partition=partition,
            ctx=ctx,
            value_store=value_store,
        )

    def dataset_end(
        self,
        *,
        dataset_name: str,
        ctx: dict[str, Any],
        value_store,
    ) -> None:
        self._dispatch(
            "dataset_end",
            dataset_name=dataset_name,
            ctx=ctx,
            value_store=value_store,
        )

    def run_end(self, *, plan, ctx: dict[str, Any], summary: dict[str, Any]) -> None:
        self._dispatch("run_end", plan=plan, ctx=ctx, summary=summary)
        self._merge_hook_summaries(summary)
        summary["hooks"] = self.usage_summary()
        ctx["_hook_summary"] = summary["hooks"]

    def _merge_hook_summaries(self, summary: dict[str, Any]) -> None:
        for binding in self.hooks:
            method = getattr(binding.hook, "summary", None)
            hook_summary = method() if method is not None else None
            if not isinstance(hook_summary, dict):
                continue
            for key, value in hook_summary.items():
                if isinstance(value, list) and isinstance(summary.get(key, []), list):
                    merged = summary.setdefault(key, [])
                    for item in value:
                        if item not in merged:
                            merged.append(item)
                elif isinstance(value, dict) and isinstance(summary.get(key, {}), dict):
                    summary.setdefault(key, {}).update(value)
                else:
                    summary[key] = value

    def usage_summary(self) -> dict[str, Any]:
        enabled: list[dict[str, Any]] = []
        for binding in [*self.hooks, *self._all_node_modifier_bindings()]:
            spec = binding.spec
            item = {
                "kind": spec.get("kind"),
                "events": list(spec.get("events") or []),
                "calls": binding.calls,
            }
            item.update({key: spec[key] for key in _SUMMARY_SPEC_KEYS if key in spec})
            results = _hook_results(binding.hook)
            if results:
                item["results"] = results
            enabled.append(item)
        return {"enabled": enabled}

    def _bindings_for_event(self, event: str, *, node: Any = None) -> list[HookBinding]:
        bindings = list(self.hooks)
        if node is not None and event in NODE_EVENTS:
            bindings.extend(self._node_modifier_bindings_for(node))
        return sorted(bindings, key=lambda binding: binding.order)

    def _node_modifier_bindings_for(self, node: Any) -> list[HookBinding]:
        node_id = _node_id(node)
        if node_id in self._node_modifier_bindings:
            return self._node_modifier_bindings[node_id]
        bindings: list[HookBinding] = []
        execution = dict((getattr(node, "meta", {}) or {}).get("execution") or {})
        for index, raw in enumerate(list(execution.get("modifiers") or [])):
            if not isinstance(raw, dict):
                continue
            name = str(raw.get("name") or "")
            if not name:
                continue
            params = dict(raw.get("params") or {})
            hook = self._load_execution_modifier(name=name, node=node, params=params)
            events = _supported_node_events(hook)
            bindings.append(
                HookBinding(
                    hook=hook,
                    events=events,
                    spec={
                        "kind": name,
                        "source": "execution_modifier",
                        "scope": "node",
                        "node": node_id,
                        "mutates": True,
                        "events": sorted(events),
                        "params": params,
                    },
                    source="execution_modifier",
                    order=300 + index,
                )
            )
        self._node_modifier_bindings[node_id] = bindings
        return bindings

    def _load_execution_modifier(
        self,
        *,
        name: str,
        node: Any,
        params: dict[str, Any],
    ) -> Any:
        def failure(cause: BaseException) -> HookDispatchError:
            return HookDispatchError(
                kind=name,
                event="resolve",
                source="execution_modifier",
                node_id=_node_id(node),
                cause=cause,
            )

        try:
            entry = load_runtime_entry(self.registry_cfg, "execution_modifiers", name)
        except Exception as exc:
            raise failure(
                RuntimeError(f"Execution modifier {name!r} is not registered")
            ) from exc
        impl_ref = entry.get("impl")
        if not is_object_ref(impl_ref):
            raise failure(
                RuntimeError(
                    f"Execution modifier {name!r} must define string 'impl' "
                    "as 'module:object'"
                )
            )
        try:
            impl = load_object(impl_ref)
        except Exception as exc:
            raise failure(exc) from exc
        hook = impl(**params) if isinstance(impl, type) else impl
        if not _supported_node_events(hook):
            raise failure(
                TypeError(
                    "execution modifier must define at least one node lifecycle method"
                )
            )
        return hook

    def _all_node_modifier_bindings(self) -> list[HookBinding]:
        return [
            binding
            for node_bindings in self._node_modifier_bindings.values()
            for binding in node_bindings
        ]


_SUMMARY_SPEC_KEYS = ("source", "scope", "node", "mutates", "params")


def _global_binding(
    hook: Any, events: set[str], *, spec: dict[str, Any] | None = None
) -> HookBinding:
    normalized = {_normalize_hook_event(event) for event in events}
    kind = f"{type(hook).__module__}.{type(hook).__name__}"
    return HookBinding(
        hook=hook,
        events=normalized,
        spec=spec
        or {"kind": kind, "events": sorted(normalized), "source": "execution_hook"},
    )


@contextmanager
def _dispatch_errors(binding: HookBinding, event: str, node: Any) -> Iterator[None]:
    try:
        yield
    except Exception as exc:
        raise HookDispatchError(
            kind=binding.kind,
            event=event,
            cause=exc,
            source=binding.error_source,
            node_id=_node_id(node),
        ) from exc


def _hook_params(hook_cfg: dict[str, Any]) -> dict[str, Any]:
    params = dict(hook_cfg.get("params") or {})
    for key, value in hook_cfg.items():
        if key in {"kind", "events", "source", "provenance", "params"}:
            continue
        params.setdefault(key, value)
    return params


def _normalize_hook_event(event: Any) -> str:
    value = str(event).strip()
    return WHEN_ALIASES.get(value, value)


def _supported_node_events(hook: Any) -> set[str]:
    return {event for event in NODE_EVENTS if callable(getattr(hook, event, None))}


def _apply_binding_params(binding: HookBinding, call_kwargs: dict[str, Any]) -> None:
    if binding.source != "execution_modifier":
        return
    ctx = call_kwargs.get("ctx")
    if isinstance(ctx, dict):
        ctx.update(dict(binding.spec.get("params") or {}))


def _node_id(node: Any) -> str:
    return str(getattr(node, "id", "node"))


def _hook_results(hook: Any) -> dict[str, Any]:
    method = getattr(hook, "results", None)
    if method is None:
        return {}
    results = method()
    return dict(results) if isinstance(results, dict) else {}
