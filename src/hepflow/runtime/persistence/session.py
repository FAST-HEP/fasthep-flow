"""One run's persistence state: the sequence the engine and the Dask backend both follow.

``PartitionPersistence`` holds what is resolved once per run (boundary, registry, selection,
plan hash, evidence ledger, reuse report) and offers the two per-partition steps, ``reuse`` and
``persist``. Executing the partition stays with the caller: the engine runs it in process, the
Dask backend on a worker, and the backend reuses on the client but persists on the worker.
"""

from __future__ import annotations

from functools import cached_property
from pathlib import Path
from typing import Any

from hepflow.model.persistence import PersistenceSettings
from hepflow.model.plan import ExecutionPartition, ExecutionPlan
from hepflow.model.products import BoundaryProduct
from hepflow.registry.loaders import runtime_registry_from_config
from hepflow.runtime.boundary import plan_partition_boundary
from hepflow.runtime.persistence.evidence import EvidenceLedger
from hepflow.runtime.persistence.reuse import ReuseReport, reuse_partition_products
from hepflow.runtime.persistence.save import (
    persist_boundary_products,
    provisional_plan_hash,
)
from hepflow.runtime.persistence.select import (
    PersistenceSelection,
    global_side_product_nodes,
    resolve_persistence,
)
from hepflow.runtime.provenance.store import ProvenanceStore


class PartitionPersistence:
    """Selection, reuse and persist of boundary products for one run of ``plan``.

    ``plan_hash`` is taken before any partition runs; a caller that already has it (a worker
    handed the client's hash) passes it, otherwise it is computed on first use.
    """

    def __init__(
        self,
        plan: ExecutionPlan,
        *,
        outdir: str | Path,
        plan_hash: str | None = None,
    ) -> None:
        self.plan = plan
        self.outdir = outdir
        self.settings = PersistenceSettings.from_execution(plan.execution)
        self.registry = runtime_registry_from_config(plan.registry)
        self.boundary = plan_partition_boundary(plan, runtime_registry=self.registry)
        self.selection: PersistenceSelection = resolve_persistence(
            self.boundary,
            self.registry,
            self.settings,
            global_nodes=global_side_product_nodes(plan),
        )
        self.ledger = EvidenceLedger()
        self.reuse_report = ReuseReport()
        if plan_hash is not None:
            self.plan_hash = plan_hash

    @property
    def enabled(self) -> bool:
        return self.settings.mode != "off"

    @cached_property
    def plan_hash(self) -> str:
        return provisional_plan_hash(self.plan)

    def reuse(
        self, partition: ExecutionPartition, *, store: ProvenanceStore | None
    ) -> list[BoundaryProduct] | None:
        """The partition's restored products, or ``None`` to run it."""
        return reuse_partition_products(
            self.plan,
            partition,
            boundary=self.boundary,
            selection=self.selection,
            settings=self.settings,
            registry=self.registry,
            outdir=self.outdir,
            plan_hash=self.plan_hash,
            report=self.reuse_report,
            ledger=self.ledger,
            store=store,
        )

    def persist(
        self,
        products: list[BoundaryProduct],
        *,
        store: ProvenanceStore | None,
        attempt_id: str,
        hook_results: list[dict[str, Any]] | None = None,
    ) -> list[BoundaryProduct]:
        """The products with their manifests recorded; unchanged when persistence is off."""
        if not self.enabled:
            return products
        return persist_boundary_products(
            products,
            self.selection,
            plan=self.plan,
            settings=self.settings,
            outdir=self.outdir,
            store=store,
            attempt_id=attempt_id,
            plan_hash=self.plan_hash,
            hook_results=hook_results,
        )

    def summary(self) -> dict[str, Any]:
        summary: dict[str, Any] = self.selection.to_dict()
        if self.ledger.consumptions:
            summary["consumed"] = list(self.ledger.consumptions)
        if self.settings.reuse:
            summary["reuse"] = self.reuse_report.to_dict()
        return summary
