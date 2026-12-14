from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
from typing import Any, Literal, TypeVar

from hepflow.model.hook_events import validate_event

HookMode = Literal["observe", "augment", "modify"]

F = TypeVar("F", bound=Callable[..., Any])


def on(event: str) -> Callable[[F], F]:
    """Bind a function or method to a hook event, for example ``@on("run.partition_end")``."""
    name = validate_event(event)

    def decorate(func: F) -> F:
        events = tuple(getattr(func, "__hook_events__", ()))
        func.__hook_events__ = (*events, name)  # type: ignore[attr-defined]
        return func

    return decorate


def hook(**attrs: Any) -> Callable[[F], F]:
    """Declare the attributes (``name``, ``mode``, ``scopes``) of a function hook."""

    def decorate(func: F) -> F:
        func.__hook_attrs__ = dict(attrs)  # type: ignore[attr-defined]
        return func

    return decorate


class Hook:
    """A sidecar that reacts to lifecycle events; the methods are bound with ``@on``.

    ``mode`` says what the hook may do: ``observe`` only reads (it may still write
    artifacts such as a usage report), ``augment`` may change the context, ``modify``
    may change node inputs, outputs or the plan. ``Params`` is an optional
    ``msgspec.Struct`` that declares the parameters, their types and defaults;
    ``provides_context`` names the context symbols the hook adds.
    """

    name: str | None = None
    mode: HookMode = "observe"
    scopes: tuple[str, ...] = ("run",)
    Params: type | None = None
    provides_context: tuple[str, ...] = ()

    def __init__(self, params: Any = None) -> None:
        self.params = params

    def results(self) -> dict[str, Any]:
        """Records that travel with the hook's usage summary (they survive remote workers)."""
        return {}

    def summary(self) -> dict[str, Any]:
        """Entries merged into the run summary by the process that ends the run."""
        return {}


def hook_methods(cls: type) -> dict[str, list[str]]:
    """Map each event to the names of the ``@on`` methods of ``cls``, in definition order."""
    declared: dict[str, tuple[str, ...]] = {}
    for klass in reversed(cls.__mro__):
        for name, value in vars(klass).items():
            events = getattr(value, "__hook_events__", None)
            if events:
                declared[name] = tuple(events)
    methods: dict[str, list[str]] = {}
    for name, events in declared.items():
        for event in events:
            methods.setdefault(event, []).append(name)
    return methods


class ExecutionHook:
    """Runtime callback base class for lifecycle hook implementations."""

    name: str | None = None

    def __init__(self, **params: Any) -> None:
        self.params = dict(params)

    def partition_start(self, *, partition, ctx: dict[str, Any]) -> None:
        pass

    def before_node(self, *, node, inputs: dict[str, Any], ctx: dict[str, Any]) -> None:
        pass

    def after_node(
        self,
        *,
        node,
        inputs: dict[str, Any],
        outputs: Any,
        ctx: dict[str, Any],
    ) -> None:
        pass

    @contextmanager
    def around_node(self, *, node, inputs: dict[str, Any], ctx: dict[str, Any]):
        pass

    def on_node_error(
        self,
        *,
        node,
        inputs: dict[str, Any],
        ctx: dict[str, Any],
        exc: BaseException,
    ) -> None:
        pass

    def partition_end(self, *, partition, ctx: dict[str, Any], value_store) -> None:
        pass

    def dataset_end(
        self,
        *,
        dataset_name: str,
        ctx: dict[str, Any],
        value_store,
    ) -> None:
        pass

    def run_end(self, *, plan, ctx: dict[str, Any], summary: dict[str, Any]) -> None:
        pass

    def results(self) -> dict[str, Any]:
        """Records that travel with the hook's usage summary.

        Unlike ``summary()`` (merged into the run summary on the process that
        calls ``run_end``), ``results()`` is part of ``usage_summary()``, which
        every backend returns from the place where the hook ran, so it
        survives partition tasks on remote workers.
        """
        return {}
