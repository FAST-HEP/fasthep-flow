from __future__ import annotations

from typing import Any

from hepflow.runtime.provenance.model import (
    ExecutionRecord,
    OperationRecord,
    ResolvedResourceRecord,
)


class ProvenanceStore:
    """Mutable collection of execution operations and resolved resources."""

    def __init__(self) -> None:
        self._executions: dict[str, ExecutionRecord] = {}
        self._resources: dict[str, ResolvedResourceRecord] = {}

    def register_operation_record(
        self,
        execution: ExecutionRecord,
        operation: OperationRecord,
    ) -> None:
        current = self._executions.get(execution.id)
        operations = [*(current.operations if current else []), operation]
        self._executions[execution.id] = ExecutionRecord(
            id=execution.id,
            node_id=execution.node_id,
            impl=execution.impl,
            role=execution.role,
            dataset=execution.dataset,
            partition=execution.partition,
            operations=operations,
        )

    def register_resource_record(
        self,
        resource_id: str,
        record: dict[str, Any] | ResolvedResourceRecord,
    ) -> None:
        if isinstance(record, ResolvedResourceRecord):
            self._register_resolved_resource_record(resource_id, record)
            return
        self._register_resolved_resource_record(
            resource_id,
            ResolvedResourceRecord.from_obj(
                resource_id,
                record,
            ),
        )

    def merge(self, other: ProvenanceStore) -> None:
        for execution in other.executions().values():
            for operation in execution.operations:
                self.register_operation_record(execution, operation)
        for resource_id, resource in other.resources().items():
            self._register_resolved_resource_record(resource_id, resource)

    def executions(self) -> dict[str, ExecutionRecord]:
        return dict(self._executions)

    def resources(self) -> dict[str, ResolvedResourceRecord]:
        return dict(self._resources)

    def serialise_resources(self) -> dict[str, dict[str, Any]]:
        return {
            resource_id: resource.to_record()
            for resource_id, resource in sorted(self._resources.items())
        }

    def serialise_executions(self) -> dict[str, dict[str, Any]]:
        return {
            execution_id: execution.to_record()
            for execution_id, execution in self._executions.items()
        }

    def _register_resolved_resource_record(
        self,
        resource_id: str,
        record: ResolvedResourceRecord,
    ) -> None:
        existing = self._resources.get(resource_id)
        if existing is None:
            self._resources[resource_id] = record
            return
        if existing.to_record() == record.to_record():
            return
        existing_selected = existing.to_record().get("selected") or {}
        new_selected = record.to_record().get("selected") or {}
        raise ValueError(
            f"Resource {resource_id!r} changed during execution: "
            f"first sha256={existing_selected.get('sha256')!r}, "
            f"later sha256={new_selected.get('sha256')!r}, "
            f"first resolved_path={existing_selected.get('resolved_path')!r}, "
            f"later resolved_path={new_selected.get('resolved_path')!r}"
        )

    def validate(self) -> None:
        missing = sorted(
            {
                resource_id
                for execution in self._executions.values()
                for operation in execution.operations
                for resource_id in operation.inputs.resources
                if resource_id not in self._resources
            }
        )
        if missing:
            raise ValueError(
                "Runtime provenance references unresolved resources: "
                + ", ".join(missing)
            )


__all__ = ["ProvenanceStore"]
