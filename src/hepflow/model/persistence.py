"""Typed persistence records: how a product was stored and how to read it back.

The schema is ``docs/execution/persistence.md``. This module holds the leaf types
that ``ArtifactReference`` carries; it imports nothing from ``hepflow.model.io``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

import msgspec

from hepflow.model.records import Record


class StorageCall(Record, frozen=True):
    """The save or load implementation recorded with a storage binding."""

    implementation: str
    version: str
    params: dict[str, Any] = msgspec.field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_text(self, "implementation", "version")


class StorageBinding(Record, frozen=True, omit_defaults=True):
    """What was written for a product and how it is read back (published binding)."""

    capability: str
    capability_version: str
    container: str
    save: StorageCall
    load: StorageCall
    variant: str | None = None
    locator: str | None = None

    def __post_init__(self) -> None:
        _require_text(self, "capability", "capability_version", "container")


def _require_text(record: Any, *names: str) -> None:
    for name in names:
        if not getattr(record, name).strip():
            raise ValueError(f"{type(record).__name__}.{name} is required")


@dataclass(frozen=True, slots=True)
class SavedPayload:
    """One file a ``save`` callable wrote, named relative to the product folder."""

    path: str
    role: str | None = None


@dataclass(frozen=True, slots=True)
class SaveOutcome:
    """What a ``save`` callable reports. Flow stats and checksums the payloads."""

    payloads: tuple[SavedPayload, ...]
    variant: str | None = None
    locator: str | None = None


@dataclass(frozen=True, slots=True)
class PersistenceCapability:
    """A registered way to save and load one product kind.

    ``save(value, *, root, params, identity) -> SaveOutcome`` writes below ``root``;
    ``load(root, payloads, *, params, variant, locator) -> value`` reads back the
    payload files (absolute paths). A capability without ``load`` registers, and a
    restore of its products fails with ``missing_reader``.
    """

    name: str
    version: str
    kind: str
    container: str
    save: Callable[..., SaveOutcome] | None = None
    load: Callable[..., Any] | None = None
    variants: tuple[str, ...] = ()
    params: Mapping[str, Any] = field(default_factory=dict)


PERSISTENCE_MODES = ("off", "all", "selected")


@dataclass(frozen=True, slots=True)
class PersistenceSettings:
    """``execution.persistence``: the run-level persistence switch.

    ``off`` persists nothing (the default). ``all`` persists every boundary product whose
    kind has a capability. ``selected`` persists products chosen in ``products`` and kinds
    whose registry boundary representation is ``persist``. An entry of ``products`` (key
    ``<node id>:<output name>``) overrides the mode: ``false`` never, ``true`` with the
    kind's only capability, a string with that capability. ``reuse`` lets a restarted run
    take a partition's products from published sets of the same plan instead of running the
    producers again (restart, not a cache: no lookup across plans).
    """

    mode: str = "off"
    root: str | None = None
    products: Mapping[str, bool | str] = field(default_factory=dict)
    reuse: bool = False

    @classmethod
    def from_execution(cls, execution: Mapping[str, Any] | None) -> PersistenceSettings:
        raw = (execution or {}).get("persistence")
        return cls(**normalize_persistence(raw)) if raw else cls()


def normalize_persistence(raw: Any) -> dict[str, Any]:
    """Validate ``execution.persistence``; ``{}`` when nothing is persisted."""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError("execution.persistence must be a mapping")
    unknown = set(raw) - {"mode", "root", "products", "reuse"}
    if unknown:
        raise ValueError(
            f"execution.persistence has unknown keys {sorted(unknown)}; "
            "allowed: mode, root, products, reuse"
        )
    mode = raw.get("mode", "off")
    if mode not in PERSISTENCE_MODES:
        raise ValueError(
            f"execution.persistence.mode must be one of {PERSISTENCE_MODES}; got {mode!r}"
        )
    root = raw.get("root")
    if root is not None and (not isinstance(root, str) or not root.strip()):
        raise ValueError("execution.persistence.root must be a non-empty string")
    products = raw.get("products") or {}
    if not isinstance(products, dict):
        raise ValueError("execution.persistence.products must be a mapping")
    for key, choice in products.items():
        if ":" not in str(key):
            raise ValueError(
                f"execution.persistence.products key {key!r} must be "
                "'<node id>:<output name>'"
            )
        if not isinstance(choice, bool | str):
            raise ValueError(
                f"execution.persistence.products[{key!r}] must be true, false or a "
                "capability name"
            )
    reuse = raw.get("reuse", False)
    if not isinstance(reuse, bool):
        raise ValueError("execution.persistence.reuse must be a boolean")
    if mode == "off":
        if products:
            raise ValueError(
                "execution.persistence.products is set but mode is off; "
                "choose mode: selected or all"
            )
        return {}
    result: dict[str, Any] = {"mode": mode}
    if reuse:
        result["reuse"] = True
    if root is not None:
        result["root"] = root.strip()
    if products:
        result["products"] = dict(products)
    return result
