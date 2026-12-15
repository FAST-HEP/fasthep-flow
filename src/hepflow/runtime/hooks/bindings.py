"""One bound hook: its handlers, order, mode and error policy."""

from __future__ import annotations

import logging
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from types import MappingProxyType
from typing import Any

from hepflow.model.hook_events import NODE_RUN_EVENTS
from hepflow.model.hooks import hook_methods

log = logging.getLogger(__name__)

#: At one event ``modify`` runs before ``augment`` before ``observe``.
MODE_RANK = {"modify": 0, "augment": 1, "observe": 2}

HOOK_ORDER = 100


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
            f"Error {source} {kind!r} failed during {event.removeprefix('run.')}{node_text}: {cause}"
        )


@dataclass(slots=True)
class HookBinding:
    """One hook with the events it answers to."""

    hook: Any
    events: set[str]
    handlers: dict[str, list[Callable[..., Any]]]
    spec: dict[str, Any]
    source: str = "hook"
    order: int = HOOK_ORDER
    index: int = 0
    mode: str = "observe"
    scope: str = "run"
    at: tuple[str, ...] = ()
    on_error: str = "fail"
    calls: int = 0
    errors: list[dict[str, Any]] = field(default_factory=list)
    #: results of partitions that were reused, merged into the hook's own in the summary
    restored: dict[str, Any] = field(default_factory=dict)

    @property
    def kind(self) -> str:
        return str(self.spec.get("kind") or type(self.hook).__name__)

    @property
    def error_source(self) -> str:
        return str(self.spec.get("source") or self.source)

    @property
    def sort_key(self) -> tuple[int, int, int]:
        return (self.order, MODE_RANK.get(self.mode, 2), self.index)

    def answers(self, event: str, node: Any = None) -> bool:
        if event not in self.events or event not in self.handlers:
            return False
        if self.scope == "node" and event in NODE_RUN_EVENTS:
            return node is not None and any(
                fnmatchcase(str(getattr(node, "id", "")), pattern)
                for pattern in self.at
            )
        return True

    def view(self, kwargs: dict[str, Any]) -> dict[str, Any]:
        """``kwargs`` with ``ctx`` read-only for an ``observe`` hook."""
        ctx = kwargs.get("ctx")
        if self.mode == "observe" and isinstance(ctx, dict):
            return {**kwargs, "ctx": MappingProxyType(ctx)}
        return kwargs

    @contextmanager
    def guarded(self, event: str, node: Any) -> Iterator[None]:
        try:
            yield
        except Exception as exc:
            node_id = None if node is None else str(getattr(node, "id", "node"))
            if self.on_error == "warn":
                self.errors.append(
                    {
                        "event": event,
                        "node": node_id,
                        "error": f"{type(exc).__name__}: {exc}",
                    }
                )
                log.warning("Hook %r failed during %s: %s", self.kind, event, exc)
                return
            raise HookDispatchError(
                kind=self.kind,
                event=event,
                cause=exc,
                source=self.error_source,
                node_id=node_id,
            ) from exc


def handlers_for(hook: Any, events: set[str]) -> dict[str, list[Callable[..., Any]]]:
    """The bound callables of ``hook`` per event, for the events in ``events``."""
    if (
        not isinstance(hook, type)
        and callable(hook)
        and hasattr(hook, "__hook_events__")
    ):
        return {event: [hook] for event in hook.__hook_events__ if event in events}
    return {
        event: [getattr(hook, name) for name in names]
        for event, names in hook_methods(type(hook)).items()
        if event in events
    }


__all__ = [
    "HOOK_ORDER",
    "MODE_RANK",
    "HookBinding",
    "HookDispatchError",
    "handlers_for",
]
