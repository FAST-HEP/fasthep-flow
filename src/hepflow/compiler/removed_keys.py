"""Workflow keys that stage (c) of the hooks epic replaced by ``hooks:`` bindings."""

from __future__ import annotations

from typing import Any


def reject_removed_keys(doc: dict[str, Any]) -> None:
    """Raise a ``ValueError`` naming ``hooks:`` for each key that hooks replaced."""
    if "observers" in doc:
        raise ValueError(
            "Top-level 'observers' was replaced by 'hooks': bind the hook with "
            "'kind', 'scope: node' and 'at' (see docs/extending/hooks.md)"
        )
    sources = doc.get("sources")
    for name, cfg in sources.items() if isinstance(sources, dict) else ():
        if isinstance(cfg, dict) and "inspect" in cfg:
            raise ValueError(
                f"sources.{name}.inspect was replaced by 'hooks': bind an observe hook "
                f"with 'scope: node' and 'at: read.{name}'"
            )
    analysis = doc.get("analysis")
    stages = analysis.get("stages") if isinstance(analysis, dict) else None
    for index, stage in enumerate(stages if isinstance(stages, list) else ()):
        if not isinstance(stage, dict):
            continue
        label = stage.get("id") or f"#{index}"
        if "inspect" in stage:
            raise ValueError(
                f"Stage {label}: 'inspect' was replaced by 'hooks': bind an observe hook "
                f"with 'scope: node' and 'at: stage.{label}'"
            )
        execution = stage.get("execution")
        if isinstance(execution, dict) and "modifiers" in execution:
            raise ValueError(
                f"Stage {label}: 'execution.modifiers' was replaced by 'hooks': bind a "
                f"modify hook with 'scope: node' and 'at: stage.{label}'"
            )
