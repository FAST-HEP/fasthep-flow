from __future__ import annotations

from typing import Any

from hepflow.backends.model import Backend
from hepflow.model.plan import ExecutionPlan
from hepflow.registry.backends import resolve_backend_entry
from hepflow.registry.loaders import load_object


def load_backend(
    plan: ExecutionPlan,
    *,
    registry_cfg: dict[str, Any] | None = None,
) -> Backend:
    registry = registry_cfg or plan.registry
    key, entry = resolve_backend_entry(
        registry,
        plan.execution,
        provenance=plan.provenance,
    )
    impl_ref = _backend_impl_ref(key, entry)
    impl = load_object(impl_ref)
    backend = impl() if isinstance(impl, type) else impl
    if not hasattr(backend, "run"):
        raise TypeError(f"Backend implementation '{impl_ref}' does not provide run()")
    return backend


def _backend_impl_ref(key: str, entry: dict[str, Any]) -> str:
    impl_ref = entry.get("impl")
    if not isinstance(impl_ref, str):
        raise TypeError(f"Backend registry entry '{key}' must define string 'impl'")
    return impl_ref
