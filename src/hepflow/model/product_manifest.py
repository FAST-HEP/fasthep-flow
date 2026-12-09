"""The result manifest of a published product set (``docs/execution/persistence.md``)."""

from __future__ import annotations

from hepflow.model.persistence import StorageBinding
from hepflow.model.records import Record

PRODUCT_MANIFEST_SCHEMA_VERSION = "2"


class PayloadRef(Record, frozen=True, omit_defaults=True):
    """One payload file: a location relative to the manifest folder, size, checksum."""

    uri: str
    size_bytes: int
    sha256: str
    role: str | None = None


class ProductEntry(Record, frozen=True, omit_defaults=True):
    """One product instance in a manifest."""

    producer_node: str
    output_name: str
    product_kind: str
    scope: str
    storage: StorageBinding
    payloads: tuple[PayloadRef, ...]
    dataset_name: str | None = None


class ProductManifest(Record, frozen=True):
    """``manifest.json`` of a product set; its presence is publication."""

    plan_hash: str
    root: str
    products: tuple[ProductEntry, ...]
    evidence: str
    evidence_sha256: str = ""
    schema_version: str = PRODUCT_MANIFEST_SCHEMA_VERSION
