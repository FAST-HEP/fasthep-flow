"""The builtin, profile, workflow layering shared by registry, execution and execution hooks."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from hepflow.compiler.context import CompileContext
from hepflow.compiler.profiles import ProfileExpansion, ProfileLoader


@dataclass(frozen=True, slots=True)
class ConfigLayer:
    """One source of a profile-driven section: the builtin default, a profile, or the workflow."""

    name: str
    kind: str
    value: Any
    path: str | None = None


def layered(
    section: str,
    *,
    builtin: Any,
    workflow: dict[str, Any],
    context: CompileContext,
    loader: ProfileLoader,
    expansion: ProfileExpansion,
    coerce: Callable[[Any], Any],
) -> list[ConfigLayer]:
    """Layers of ``section`` in merge order: builtin, each expanded profile, the workflow.

    ``coerce`` turns the raw value of a profile or of the workflow (``None`` when absent) into the
    layer's value and raises ``ValueError`` for a malformed one.
    """
    layers = [ConfigLayer(name="builtin", kind="builtin", value=builtin)]
    for name in expansion.names:
        config, provenance = loader.load(name)
        layers.append(
            ConfigLayer(
                name=name,
                kind="profile",
                value=coerce(config.get(section)),
                path=provenance["path"],
            )
        )
    layers.append(
        ConfigLayer(
            name="workflow",
            kind="workflow",
            value=coerce(workflow.get(section)),
            path=str(context.workflow_path),
        )
    )
    return layers


def provenance_layers(layers: list[ConfigLayer]) -> list[dict[str, str]]:
    """The provenance record of ``layers``: name and kind, plus the path when there is one."""
    return [
        {"name": layer.name, "kind": layer.kind}
        | ({"path": str(layer.path)} if layer.path is not None else {})
        for layer in layers
    ]
