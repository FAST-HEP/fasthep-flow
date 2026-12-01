from __future__ import annotations

from typing import Any

from hepflow.model.component_spec import RuntimeComponentSpec
from hepflow.registry.loaders import load_object
from hepflow.registry.refs import is_object_ref


def load_hook_spec(
    registry_cfg: dict[str, Any],
    kind: str,
) -> RuntimeComponentSpec:
    spec_ref = _object_ref(registry_cfg, kind, "spec")
    return RuntimeComponentSpec.from_obj(load_object(spec_ref))


def hook_spec_events(spec: RuntimeComponentSpec) -> list[str]:
    events = dict(spec.lifecycle or {}).get("events")
    return _checked_string_list(
        [] if events is None else events, spec, "lifecycle.events"
    )


def hook_spec_context_symbols(spec: RuntimeComponentSpec) -> list[str]:
    context = dict(spec.result or {}).get("context") or []
    return _checked_string_list(context, spec, "result.context")


def _checked_string_list(
    value: Any, spec: RuntimeComponentSpec, where: str
) -> list[str]:
    if not isinstance(value, list) or not all(
        isinstance(item, str) and item for item in value
    ):
        raise ValueError(f"Hook spec {spec.name!r} {where} must be a list of strings")
    return list(value)


def load_hook_impl(
    registry_cfg: dict[str, Any],
    kind: str,
) -> Any:
    return load_object(_object_ref(registry_cfg, kind, "impl"))


def _object_ref(registry_cfg: dict[str, Any], kind: str, key: str) -> str:
    ref = _hook_entry(registry_cfg, kind).get(key)
    if not is_object_ref(ref):
        raise TypeError(
            f"Execution hook '{kind}' must define string '{key}' as 'module:object'"
        )
    return str(ref)


def _hook_entry(registry_cfg: dict[str, Any], kind: str) -> dict[str, Any]:
    hooks = dict((registry_cfg or {}).get("hooks") or {})
    entry = hooks.get(kind)
    if not isinstance(entry, dict):
        raise KeyError(f"Unknown execution hook kind '{kind}'")
    return entry
