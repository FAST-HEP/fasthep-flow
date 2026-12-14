"""The event vocabulary of hooks: ``<phase>.<event>``.

Only the ``run`` phase has events today. ``compile.*`` (stage b) and ``post.*`` (stage e) are
reserved so an author gets a clear message instead of an unknown-event error.
"""

from __future__ import annotations

NODE_RUN_EVENTS: frozenset[str] = frozenset(
    {"run.before_node", "run.around_node", "run.after_node", "run.on_node_error"}
)

RUN_EVENTS: frozenset[str] = (
    frozenset(
        {"run.partition_start", "run.partition_end", "run.dataset_end", "run.end"}
    )
    | NODE_RUN_EVENTS
)

#: Scopes a binding may use, per event (``node`` needs ``at:``).
EVENT_SCOPES: dict[str, frozenset[str]] = {
    "run.partition_start": frozenset({"run", "dataset", "partition"}),
    "run.partition_end": frozenset({"run", "dataset", "partition"}),
    "run.dataset_end": frozenset({"run", "dataset"}),
    "run.end": frozenset({"run"}),
    **{event: frozenset({"run", "partition", "node"}) for event in NODE_RUN_EVENTS},
}

SCOPES: frozenset[str] = frozenset({"run", "dataset", "partition", "node"})

_RESERVED_PREFIXES = ("compile.", "post.")


def validate_event(event: str) -> str:
    """Return ``event`` if it is a known hook event, else raise ``ValueError``."""
    name = str(event).strip()
    if name.startswith(_RESERVED_PREFIXES):
        raise ValueError(f"Hook event {name!r} is not implemented yet")
    if name not in RUN_EVENTS:
        raise ValueError(
            f"Unknown hook event {name!r}. Expected one of {sorted(RUN_EVENTS)}"
        )
    return name


__all__ = [
    "EVENT_SCOPES",
    "NODE_RUN_EVENTS",
    "RUN_EVENTS",
    "SCOPES",
    "validate_event",
]
