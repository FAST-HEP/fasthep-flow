"""Toy hooks in the ``Hook`` shape (classes with ``Params`` and a function hook)."""

from __future__ import annotations

from typing import Any

import msgspec

from hepflow.model.hooks import Hook, hook, on


class ToyContextParams(msgspec.Struct):
    value: str = "ready"


class ToyContextHook(Hook):
    """Augment: writes a context symbol, and records the events it saw."""

    name = "toy.context"
    mode = "augment"
    Params = ToyContextParams
    provides_context = ("toy_context",)

    def __init__(self, params: Any = None) -> None:
        super().__init__(params)
        self.events: list[str] = []

    @on("run.partition_start")
    def start(self, *, partition: Any, ctx: dict[str, Any]) -> None:
        self.events.append("partition_start")
        ctx["toy_context"] = self.params.value

    @on("run.before_node")
    def before(self, *, node: Any, inputs: dict[str, Any], ctx: dict[str, Any]) -> None:
        self.events.append(f"before:{node.id}")

    @on("run.after_node")
    def after(self, *, node: Any, outputs: Any, **_: Any) -> None:
        self.events.append(f"after:{node.id}")

    @on("run.end")
    def finish(self, *, summary: dict[str, Any], **_: Any) -> None:
        self.events.append("run_end")
        summary["toy_hook_events"] = list(self.events)


class ToyWatchParams(msgspec.Struct):
    label: str = "watch"
    limit: int = 3


class ToyWatchHook(Hook):
    """Observe: only counts calls."""

    name = "toy.watch"
    Params = ToyWatchParams

    def __init__(self, params: Any = None) -> None:
        super().__init__(params)
        self.seen = 0

    @on("run.partition_start")
    @on("run.partition_end")
    def count(self, **_: Any) -> None:
        self.seen += 1

    def results(self) -> dict[str, Any]:
        return {"seen": self.seen, "label": self.params.label}


@hook(name="toy.function", mode="observe")
@on("run.partition_start")
def toy_function_hook(*, partition: Any, ctx: dict[str, Any]) -> None:
    del partition, ctx


class ToyNodeHook(Hook):
    """Observe: may be bound to nodes."""

    name = "toy.node"
    scopes = ("run", "node")

    @on("run.before_node")
    def before(self, *, node: Any, **_: Any) -> None:
        pass

    @on("run.partition_start")
    def start(self, **_: Any) -> None:
        pass
