"""Typed persistence records: how a product was stored and how to read it back.

The schema is ``docs/execution/persistence.md``. This module holds the leaf types
that ``ArtifactReference`` carries; it imports nothing from ``hepflow.model.io``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import msgspec
from fasthep_toolbench.jsonio import read_json, write_json_atomic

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


PAYLOAD_FORMAT_VERSION = "2"
_PAYLOAD_IDENTITY = ("producer_node", "output_name", "product_kind", "dataset_name")


def save_json_payload(
    value: Any,
    *,
    root: Path,
    identity: Mapping[str, Any],
    name: str = "product.json",
    role: str = "data",
) -> SaveOutcome:
    """Write ``value`` as one payload file below ``root`` and report it.

    A ``save`` callable of a plain-data capability returns this. The file holds
    ``format_version``, the product ``identity`` (producer node, output name, kind and
    dataset) and the ``value``. JSON must store the value unchanged: a tuple, a non-string key
    or NaN is refused, naming the product, and an existing payload is left alone.
    """
    if Path(name).name != name:
        raise ValueError(f"a payload name is a file name, not a path: {name!r}")
    record = {key: identity.get(key) for key in _PAYLOAD_IDENTITY}
    who = (
        f"{record['product_kind']} (producer {record['producer_node']!r}, "
        f"output {record['output_name']!r}, dataset {record['dataset_name']!r})"
    )
    document = {
        "format_version": PAYLOAD_FORMAT_VERSION,
        "identity": record,
        "value": value,
    }
    write_json_atomic(Path(root) / name, document, who=who)
    return SaveOutcome(payloads=(SavedPayload(name, role=role),))


def load_json_payload(payloads: Sequence[Path]) -> Any:
    """The value in the first payload file, as ``save_json_payload`` wrote it.

    A ``load`` callable of a plain-data capability returns this. A file that is not JSON, is
    not a payload document or has another ``format_version`` raises ``ValueError`` naming it.
    """
    if not payloads:
        raise ValueError("a payload file is needed to load the value")
    path = Path(payloads[0])
    document = read_json(path, what="payload")
    if not isinstance(document, dict) or "value" not in document:
        raise ValueError(f"payload ({path}) is not a payload document")
    version = document.get("format_version")
    if version != PAYLOAD_FORMAT_VERSION:
        raise ValueError(
            f"payload ({path}) format_version {version!r} is not "
            f"{PAYLOAD_FORMAT_VERSION!r}"
        )
    return document["value"]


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
