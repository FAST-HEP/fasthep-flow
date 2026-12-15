"""Resolve the ``hooks:`` list of a workflow into the plan's validated bindings."""

from __future__ import annotations

from collections.abc import Collection
from fnmatch import fnmatchcase
from typing import Any

from hepflow.model.hook_events import EVENT_SCOPES, SCOPES, validate_event
from hepflow.registry.defaults import (
    default_runtime_registry_config,
    merge_registry_config,
)
from hepflow.runtime.hooks.loaders import load_hook, validate_hook_params

_ALLOWED_KEYS = {
    "kind",
    "scope",
    "at",
    "events",
    "params",
    "on_error",
    "enabled",
    "source",
}
_ON_ERROR = ("warn", "fail")


def hook_registry(registry: dict[str, Any] | None) -> dict[str, Any]:
    """The builtin registry with ``registry`` merged over it: what hook kinds resolve against."""
    return merge_registry_config(default_runtime_registry_config(), registry or {})


def resolve_hook_bindings(
    raw: list[dict[str, Any]],
    *,
    registry_cfg: dict[str, Any],
    node_ids: Collection[str],
) -> list[dict[str, Any]]:
    """Validate each binding against its hook and return ``{kind, source, mode, scope, at,
    events, params, on_error}`` entries with the ``Params`` defaults filled in.

    ``enabled: false`` entries are dropped. Every error names the hook.
    """
    resolved: list[dict[str, Any]] = []
    for entry in raw:
        if not isinstance(entry, dict):
            raise ValueError("hooks entries must be mappings")
        if entry.get("enabled", True) is False:
            continue
        resolved.append(_resolve_one(dict(entry), registry_cfg, node_ids))
    return resolved


def _resolve_one(
    entry: dict[str, Any], registry_cfg: dict[str, Any], node_ids: Collection[str]
) -> dict[str, Any]:
    kind = str(entry.get("kind") or "")
    if not kind:
        raise ValueError("hooks entries must define a non-empty 'kind'")
    unknown = sorted(set(entry) - _ALLOWED_KEYS)
    if unknown:
        raise ValueError(
            f"Hook {kind!r}: unknown key {unknown[0]!r}; parameters go under 'params'"
        )
    try:
        impl, desc = load_hook(registry_cfg, kind)
    except KeyError as exc:
        raise ValueError(f"Hook {kind!r} is not registered") from exc
    scope = str(entry.get("scope") or desc.scopes[0])
    if scope not in SCOPES or scope not in desc.scopes:
        raise ValueError(
            f"Hook {kind!r} does not support scope {scope!r}; it supports {list(desc.scopes)}"
        )
    at = _resolve_at(kind, scope, entry.get("at"), node_ids)
    events = _resolve_events(kind, scope, entry.get("events"), desc.events)
    on_error = str(
        entry.get("on_error") or ("warn" if desc.mode == "observe" else "fail")
    )
    if on_error not in _ON_ERROR:
        raise ValueError(f"Hook {kind!r}: on_error must be one of {list(_ON_ERROR)}")
    params = validate_hook_params(impl, kind, dict(entry.get("params") or {}))
    return {
        "kind": kind,
        "source": entry.get("source"),
        "mode": desc.mode,
        "scope": scope,
        "at": at,
        "events": events,
        "params": params,
        "on_error": on_error,
    }


def _resolve_at(
    kind: str, scope: str, raw: Any, node_ids: Collection[str]
) -> list[str]:
    if scope != "node":
        if raw:
            raise ValueError(f"Hook {kind!r}: 'at' needs scope 'node'")
        return []
    patterns = [str(raw)] if isinstance(raw, str) else [str(item) for item in raw or []]
    if not patterns:
        raise ValueError(f"Hook {kind!r}: scope 'node' needs 'at'")
    for pattern in patterns:
        if not any(fnmatchcase(node_id, pattern) for node_id in node_ids):
            raise ValueError(f"Hook {kind!r}: 'at' {pattern!r} matches no node")
    return patterns


def _resolve_events(
    kind: str, scope: str, raw: Any, supported: tuple[str, ...]
) -> list[str]:
    if raw:
        events = [validate_event(str(event)) for event in raw]
        for event in events:
            if event not in supported:
                raise ValueError(f"Hook {kind!r} has no method for event {event!r}")
    else:
        events = [event for event in supported if scope in EVENT_SCOPES[event]]
    for event in events:
        if scope not in EVENT_SCOPES[event]:
            raise ValueError(
                f"Hook {kind!r}: event {event!r} is not valid for scope {scope!r}"
            )
    if not events:
        raise ValueError(f"Hook {kind!r} has no event valid for scope {scope!r}")
    return sorted(dict.fromkeys(events))


__all__ = ["hook_registry", "resolve_hook_bindings"]
