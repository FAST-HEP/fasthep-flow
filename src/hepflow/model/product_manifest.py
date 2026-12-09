"""The result manifest of a published product set (``docs/execution/persistence.md``)."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from hepflow.model.persistence import StorageBinding
from hepflow.model.plain import to_plain

PRODUCT_MANIFEST_SCHEMA_VERSION = "1"


@dataclass(frozen=True, slots=True)
class PayloadRef:
    """One payload file: a location relative to the manifest folder, size, checksum."""

    uri: str
    size_bytes: int
    sha256: str
    role: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return to_plain(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PayloadRef:
        return cls(
            uri=str(data["uri"]),
            size_bytes=int(data["size_bytes"]),
            sha256=str(data["sha256"]),
            role=data.get("role"),
        )


@dataclass(frozen=True, slots=True)
class ProductEntry:
    """One product instance in a manifest."""

    producer_node: str
    output_name: str
    product_kind: str
    scope: str
    storage: StorageBinding
    payloads: tuple[PayloadRef, ...]
    dataset_name: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return to_plain(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ProductEntry:
        return cls(
            producer_node=str(data["producer_node"]),
            output_name=str(data["output_name"]),
            product_kind=str(data["product_kind"]),
            scope=str(data["scope"]),
            dataset_name=data.get("dataset_name"),
            storage=StorageBinding.from_dict(dict(data["storage"])),
            payloads=tuple(PayloadRef.from_dict(dict(p)) for p in data["payloads"]),
        )


@dataclass(frozen=True, slots=True)
class ProductManifest:
    """``manifest.json`` of a product set; its presence is publication."""

    plan_hash: str
    root: str
    products: tuple[ProductEntry, ...]
    evidence: str
    evidence_sha256: str = ""
    schema_version: str = PRODUCT_MANIFEST_SCHEMA_VERSION

    def to_dict(self) -> dict[str, Any]:
        return to_plain(self)
