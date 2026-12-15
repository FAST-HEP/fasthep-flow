from __future__ import annotations

from collections.abc import Callable
from typing import Any, Literal, TypeVar

import msgspec

from hepflow.model.hook_events import validate_event
from hepflow.model.products import OperationResult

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


class HookParams(msgspec.Struct, forbid_unknown_fields=True, kw_only=True):
    """Base of every hook's ``Params``.

    A field without a default is a required parameter; a field with a default is optional.
    Unknown keys are an error. A hook that accepts free-form input declares it explicitly,
    for example ``extra: dict[str, Any] = {}``.
    """


class Hook:
    """A sidecar that reacts to lifecycle events; the methods are bound with ``@on``.

    ``mode`` says what the hook may do: ``observe`` only reads (it may still write
    artifacts such as a usage report), ``augment`` may change the context, ``modify``
    may change node inputs, outputs or the plan. ``Params`` is an optional
    ``HookParams`` subclass that declares the parameters, their types and defaults;
    ``provides_context`` names the context symbols the hook adds.
    """

    name: str | None = None
    mode: HookMode = "observe"
    scopes: tuple[str, ...] = ("run",)
    Params: type[HookParams] | None = None
    provides_context: tuple[str, ...] = ()
    provides_artifacts: tuple[str, ...] = ()
    #: ``False`` means the hook reads structure or metadata, never the data it is bound to,
    #: so a source that feeds only such hooks can be read for metadata only.
    reads_data: bool = True

    def __init__(self, params: Any = None) -> None:
        if params is None and self.Params is not None:
            try:
                params = self.Params()
            except TypeError as exc:
                raise TypeError(
                    f"{type(self).__name__} has required parameters; pass them in 'params:'"
                ) from exc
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


def default_node_output(node: Any, outputs: Any) -> Any:
    """The value of ``node``'s default output in what ``run.after_node`` received as ``outputs``.

    The default output is ``stream``, else ``hist``, else the first one. A node with several
    outputs returns a mapping keyed by output name (or an ``OperationResult``); a node with one
    returns the value itself.
    """
    names = list(getattr(node, "outputs", None) or {})
    if not names:
        raise ValueError(f"Node {getattr(node, 'id', node)!r} has no outputs")
    name = "stream" if "stream" in names else "hist" if "hist" in names else names[0]
    if isinstance(outputs, OperationResult):
        return outputs.products[name]
    if isinstance(outputs, dict) and set(outputs) == set(names):
        return outputs[name]
    return outputs
