from __future__ import annotations

import copy
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from typing import Any

from hepflow.registry.defaults import (
    default_runtime_registry_config,
    merge_registry_config,
)
from hepflow.runtime.hooks.bindings import (
    HOOK_ORDER,
    HookBinding,
    HookDispatchError,
    handlers_for,
)
from hepflow.runtime.hooks.loaders import instantiate_hook, load_hook
from hepflow.runtime.hooks.results import merge_results, results_delta

_REVERSED = {"run.after_node", "run.on_node_error"}


class HookManager:
    """
    Lifecycle dispatcher for the hooks of a plan.

    Hooks (``Hook`` classes and ``@on`` functions) are bound from ``plan.hooks``; at one event
    they run ``modify`` before ``augment`` before ``observe``, in declaration order within a
    mode. A hook in ``observe`` mode gets a read-only ``ctx``; a ``modify`` hook may
    intentionally mutate inputs, outputs or ctx.
    """

    def __init__(
        self,
        hooks: list[tuple[Any, set[str]]] | None = None,
        *,
        registry_cfg: dict[str, Any] | None = None,
    ) -> None:
        self.hooks: list[HookBinding] = []
        self.registry_cfg = dict(registry_cfg or {})
        for hook, events in list(hooks or []):
            self.hooks.append(
                _hook_binding(
                    hook,
                    set(events),
                    {"kind": f"{type(hook).__module__}.{type(hook).__name__}"},
                    index=len(self.hooks),
                )
            )

    @classmethod
    def from_plan(cls, plan) -> HookManager:
        registry_cfg = merge_registry_config(
            default_runtime_registry_config(),
            plan.registry or {},
        )
        manager = cls(registry_cfg=registry_cfg)
        for index, entry in enumerate(list(getattr(plan, "hooks", []) or [])):
            events = {e for e in entry["events"] if e.startswith("run.")}
            if not events:
                continue
            impl, _ = load_hook(registry_cfg, str(entry["kind"]))
            hook = instantiate_hook(impl, dict(entry.get("params") or {}))
            manager.hooks.append(_hook_binding(hook, events, dict(entry), index=index))
        return manager

    def _dispatch(
        self,
        event: str,
        *,
        node: Any = None,
        **kwargs: Any,
    ) -> None:
        bindings = self._bindings_for_event(event, node=node)
        call_kwargs = {"node": node, **kwargs} if node is not None else kwargs
        for binding in bindings:
            binding.calls += 1
            with binding.guarded(event, node):
                view = binding.view(call_kwargs)
                for handler in binding.handlers[event]:
                    handler(**view)

    def has_event(self, event: str, *, node: Any = None) -> bool:
        return bool(self._bindings_for_event(event, node=node))

    @contextmanager
    def around_node(
        self, *, node, inputs: dict[str, Any], ctx: dict[str, Any]
    ) -> Iterator[None]:
        with ExitStack() as stack:
            for binding in self._bindings_for_event("run.around_node", node=node):
                binding.calls += 1
                with binding.guarded("run.around_node", node):
                    kwargs = {"node": node, "inputs": inputs, "ctx": ctx}
                    view = binding.view(kwargs)
                    for handler in binding.handlers["run.around_node"]:
                        stack.enter_context(handler(**view))
            yield

    def partition_start(self, *, partition, ctx: dict[str, Any]) -> None:
        self._dispatch("run.partition_start", partition=partition, ctx=ctx)

    def before_node(self, *, node, inputs: dict[str, Any], ctx: dict[str, Any]) -> None:
        self._dispatch("run.before_node", node=node, inputs=inputs, ctx=ctx)

    def after_node(
        self,
        *,
        node,
        inputs: dict[str, Any],
        outputs: Any,
        ctx: dict[str, Any],
    ) -> None:
        self._dispatch(
            "run.after_node", node=node, inputs=inputs, outputs=outputs, ctx=ctx
        )

    def on_node_error(
        self,
        *,
        node,
        inputs: dict[str, Any],
        ctx: dict[str, Any],
        exc: BaseException,
    ) -> None:
        self._dispatch("run.on_node_error", node=node, inputs=inputs, ctx=ctx, exc=exc)

    def partition_end(self, *, partition, ctx: dict[str, Any], value_store) -> None:
        self._dispatch(
            "run.partition_end",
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
            "run.dataset_end",
            dataset_name=dataset_name,
            ctx=ctx,
            value_store=value_store,
        )

    def run_end(self, *, plan, ctx: dict[str, Any], summary: dict[str, Any]) -> None:
        self._dispatch("run.end", plan=plan, ctx=ctx, summary=summary)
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

    def results_snapshot(self) -> dict[int, dict[str, Any]]:
        """Each binding's ``results()`` now, to take a partition's share against."""
        return {b.index: copy.deepcopy(_hook_results(b.hook)) for b in self.hooks}

    def results_since(
        self, snapshot: dict[int, dict[str, Any]]
    ) -> list[dict[str, Any]]:
        """The share of results added since ``snapshot``: ``{index, kind, results}`` records."""
        records: list[dict[str, Any]] = []
        for binding in self.hooks:
            delta = results_delta(
                snapshot.get(binding.index, {}), _hook_results(binding.hook)
            )
            if delta:
                records.append(
                    {"index": binding.index, "kind": binding.kind, "results": delta}
                )
        return records

    def restore_results(self, records: list[dict[str, Any]]) -> None:
        """Merge the stored share of a reused partition into the summary.

        A record that matches no binding (same index and kind) is ignored: the plan hash
        covers the bindings, so only an edited evidence file can produce one.
        """
        for record in records:
            for binding in self.hooks:
                if binding.index == record.get("index") and binding.kind == record.get(
                    "kind"
                ):
                    binding.restored = merge_results(
                        binding.restored, dict(record.get("results") or {})
                    )

    def usage_summary(self) -> dict[str, Any]:
        enabled: list[dict[str, Any]] = []
        for binding in self.hooks:
            spec = binding.spec
            item = {
                "kind": spec.get("kind"),
                "events": list(spec.get("events") or []),
                "calls": binding.calls,
            }
            item.update({key: spec[key] for key in _SUMMARY_SPEC_KEYS if key in spec})
            results = merge_results(_hook_results(binding.hook), binding.restored)
            if results:
                item["results"] = results
            if binding.errors:
                item["errors"] = list(binding.errors)
            enabled.append(item)
        return {"enabled": enabled}

    def _bindings_for_event(self, event: str, *, node: Any = None) -> list[HookBinding]:
        bindings = [b for b in self.hooks if b.answers(event, node)]
        bindings.sort(key=lambda binding: binding.sort_key)
        return list(reversed(bindings)) if event in _REVERSED else bindings


_SUMMARY_SPEC_KEYS = (
    "source",
    "mode",
    "scope",
    "at",
    "node",
    "mutates",
    "params",
    "on_error",
)


def _hook_binding(
    hook: Any, events: set[str], spec: dict[str, Any], *, index: int
) -> HookBinding:
    mode = str(spec.get("mode") or getattr(hook, "mode", "observe"))
    spec = {
        "source": "hook",
        **spec,
        "events": sorted(events),
        "mode": mode,
    }
    return HookBinding(
        hook=hook,
        events=events,
        handlers=handlers_for(hook, events),
        spec=spec,
        source=str(spec["source"] or "hook"),
        index=index,
        mode=mode,
        scope=str(spec.get("scope") or "run"),
        at=tuple(spec.get("at") or ()),
        on_error=str(spec.get("on_error") or ("warn" if mode == "observe" else "fail")),
        order=HOOK_ORDER,
    )


def _node_id(node: Any) -> str:
    return str(getattr(node, "id", "node"))


def _hook_results(hook: Any) -> dict[str, Any]:
    method = getattr(hook, "results", None)
    if method is None:
        return {}
    results = method()
    return dict(results) if isinstance(results, dict) else {}


__all__ = ["HookDispatchError", "HookManager"]
