from __future__ import annotations

from typing import Any

from hepflow.compiler.context import CompileContext
from hepflow.compiler.layers import layered
from hepflow.compiler.profiles import ProfileExpansion, ProfileLoader
from hepflow.registry.defaults import builtin_registry_config
from hepflow.registry.merge import (
    RegistryLayer,
    RegistryMergeResult,
    merge_registry_layers,
)


def merge_workflow_registry(
    workflow: dict[str, Any],
    *,
    context: CompileContext,
    loader: ProfileLoader,
    expansion: ProfileExpansion,
) -> RegistryMergeResult:
    """Merge builtin, profile and workflow registries (the profiles are already expanded)."""
    layers = layered(
        "registry",
        builtin=builtin_registry_config(),
        workflow=workflow,
        context=context,
        loader=loader,
        expansion=expansion,
        coerce=lambda raw: dict(raw or {}),
    )
    result = merge_registry_layers(
        [
            RegistryLayer(
                name=layer.name, kind=layer.kind, registry=layer.value, path=layer.path
            )
            for layer in layers
        ]
    )
    result.provenance["optional_profiles_skipped"] = expansion.skipped_optional
    return result
