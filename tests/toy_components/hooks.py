"""Toy hooks in the ``Hook`` shape (classes with ``Params`` and a function hook)."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from hepflow.model.hooks import Hook, HookParams, hook, on


class ToyContextParams(HookParams):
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


class ToyWatchParams(HookParams):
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


class ToyOrderHook(Hook):
    """Augment: writes ``ctx["_modifier_events"]`` around the ``stage.Scale`` node."""

    name = "toy.order"
    mode = "augment"

    @on("run.around_node")
    @contextmanager
    def around(self, *, node: Any, ctx: dict[str, Any], **_: Any) -> Iterator[None]:
        if node.id == "stage.Scale":
            ctx.setdefault("_modifier_events", []).append("global.around.enter")
        try:
            yield
        finally:
            if node.id == "stage.Scale":
                ctx.setdefault("_modifier_events", []).append("global.around.exit")

    @on("run.before_node")
    def before(self, *, node: Any, ctx: dict[str, Any], **_: Any) -> None:
        if node.id == "stage.Scale":
            ctx.setdefault("_modifier_events", []).append("global.before")

    @on("run.after_node")
    def after(self, *, node: Any, ctx: dict[str, Any], **_: Any) -> None:
        if node.id == "stage.Scale":
            ctx.setdefault("_modifier_events", []).append("global.after")


class ToyBrokenObserver(Hook):
    """Observe: raises at partition start."""

    name = "toy.broken_observer"

    @on("run.partition_start")
    def start(self, **_: Any) -> None:
        raise RuntimeError("observer broke")


class ToyBrokenAugmenter(Hook):
    """Augment: raises at partition start."""

    name = "toy.broken_augmenter"
    mode = "augment"

    @on("run.partition_start")
    def start(self, **_: Any) -> None:
        raise RuntimeError("augmenter broke")


class ToyCtxWriter(Hook):
    """Observe, but tries to write the context: it must not be able to."""

    name = "toy.ctx_writer"

    @on("run.partition_start")
    def start(self, *, ctx: Any, **_: Any) -> None:
        ctx["leak"] = 1


class ToyOrderProbe(Hook):
    """Appends ``<label>`` to ``ctx["order"]``; one subclass per mode."""

    label = "?"

    @on("run.partition_start")
    def start(self, *, ctx: Any, **_: Any) -> None:
        ctx.setdefault("order", []).append(self.label)


class ToyModifyProbe(ToyOrderProbe):
    name = "toy.probe_modify"
    mode = "modify"
    label = "modify"


class ToyAugmentProbe(ToyOrderProbe):
    name = "toy.probe_augment"
    mode = "augment"
    label = "augment"


class ToyObserveHook(Hook):
    """Observe, bound to nodes with ``at:``: records what each node produced."""

    name = "toy.observe"
    scopes = ("node",)
    reads_data = False

    def __init__(self, params: Any = None) -> None:
        super().__init__(params)
        self.seen: list[dict[str, Any]] = []

    @on("run.after_node")
    def after(self, *, node: Any, outputs: Any, **_: Any) -> None:
        keys = sorted(outputs) if isinstance(outputs, dict) else []
        self.seen.append(
            {"node": node.id, "type": type(outputs).__name__, "keys": keys}
        )

    def results(self) -> dict[str, Any]:
        return {"seen": list(self.seen)}


class ToyModifyParams(HookParams):
    label: str = "A"
    field: str = ""


class ToyModifyHook(Hook):
    """Modify, bound to a node with ``at:``: adds a field before, a flag after, wraps around."""

    name = "toy.modify"
    mode = "modify"
    scopes = ("node",)
    Params = ToyModifyParams

    def _record(self, ctx: dict[str, Any], event: str) -> None:
        ctx.setdefault("_modifier_events", []).append(f"{self.params.label}.{event}")

    @on("run.before_node")
    def before(self, *, inputs: dict[str, Any], ctx: dict[str, Any], **_: Any) -> None:
        self._record(ctx, "before")
        stream = dict(inputs["stream"])
        if self.params.field:
            stream[self.params.field] = [value + 1 for value in stream["pt"]]
        inputs["stream"] = stream

    @on("run.around_node")
    @contextmanager
    def around(self, *, ctx: dict[str, Any], **_: Any) -> Iterator[None]:
        self._record(ctx, "around.enter")
        try:
            yield
        finally:
            self._record(ctx, "around.exit")

    @on("run.after_node")
    def after(self, *, outputs: dict[str, Any], ctx: dict[str, Any], **_: Any) -> None:
        self._record(ctx, "after")
        stream = dict(outputs.get("stream") or {})
        stream[f"{self.params.label}_after"] = True
        outputs["stream"] = stream


class ToyFailingModify(Hook):
    """Modify: raises at ``before_node``."""

    name = "toy.fail_before"
    mode = "modify"
    scopes = ("node",)

    @on("run.before_node")
    def before(self, **_: Any) -> None:
        raise ValueError("before boom")
