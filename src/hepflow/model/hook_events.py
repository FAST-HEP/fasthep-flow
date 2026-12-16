"""The event vocabulary of hooks: ``<phase>.<event>``.

The ``compile`` and ``run`` phases have events. ``post.*`` (stage e) is reserved so an author
gets a clear message instead of an unknown-event error.
"""

from __future__ import annotations

from typing import Any

NODE_RUN_EVENTS: frozenset[str] = frozenset(
    {"run.before_node", "run.around_node", "run.after_node", "run.on_node_error"}
)

RUN_EVENTS: frozenset[str] = (
    frozenset(
        {"run.partition_start", "run.partition_end", "run.dataset_end", "run.end"}
    )
    | NODE_RUN_EVENTS
)

#: ``compile.param`` and ``compile.node`` are bound by a component spec, not by ``hooks:``.
COMPILE_EVENTS: frozenset[str] = frozenset(
    {
        "compile.after_datasets",
        "compile.after_compile",
        "compile.param",
        "compile.node",
    }
)

#: Scopes a binding may use, per event (``node`` needs ``at:``).
EVENT_SCOPES: dict[str, frozenset[str]] = {
    "run.partition_start": frozenset({"run", "dataset", "partition"}),
    "run.partition_end": frozenset({"run", "dataset", "partition"}),
    "run.dataset_end": frozenset({"run", "dataset"}),
    "run.end": frozenset({"run"}),
    **{event: frozenset({"run", "partition", "node"}) for event in NODE_RUN_EVENTS},
    "compile.after_datasets": frozenset({"run", "dataset"}),
    "compile.after_compile": frozenset({"run", "dataset"}),
    "compile.param": frozenset({"node"}),
    "compile.node": frozenset({"node"}),
}

SCOPES: frozenset[str] = frozenset({"run", "dataset", "partition", "node"})

_RESERVED_PREFIXES = ("post.",)


def run_bindings(bindings: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The entries of ``plan.hooks`` that answer a ``run.*`` event (the compile ones do not run)."""
    return [
        binding
        for binding in bindings
        if any(str(event).startswith("run.") for event in binding["events"])
    ]


def validate_event(event: str) -> str:
    """Return ``event`` if it is a known hook event, else raise ``ValueError``."""
    name = str(event).strip()
    if name.startswith(_RESERVED_PREFIXES):
        raise ValueError(
            f"Hook event {name!r} is not implemented yet: post.* is reserved for hooks that "
            "run after the run on published products (docs/extending/hooks.md, "
            "'Post hooks (reserved)')"
        )
    if name not in RUN_EVENTS and name not in COMPILE_EVENTS:
        known = sorted(RUN_EVENTS | COMPILE_EVENTS)
        raise ValueError(f"Unknown hook event {name!r}. Expected one of {known}")
    return name


__all__ = [
    "COMPILE_EVENTS",
    "EVENT_SCOPES",
    "NODE_RUN_EVENTS",
    "RUN_EVENTS",
    "SCOPES",
    "run_bindings",
    "validate_event",
]
