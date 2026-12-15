from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

import msgspec

from hepflow.model.component_spec import RuntimeComponentSpec
from hepflow.model.hook_events import validate_event
from hepflow.model.hooks import HookMode, HookParams, hook_methods
from hepflow.registry.loaders import load_object
from hepflow.registry.refs import is_object_ref


@dataclass(frozen=True, slots=True)
class HookDescription:
    """What Flow knows about a registered hook without running it."""

    name: str
    mode: HookMode
    scopes: tuple[str, ...]
    events: tuple[str, ...]
    params_schema: dict[str, Any]
    provides_context: tuple[str, ...]
    provides_artifacts: tuple[str, ...] = ()
    reads_data: bool = True


def describe_hook(
    impl: Any, spec: RuntimeComponentSpec | None = None
) -> HookDescription:
    """Describe a hook class or ``@on`` function; a registry ``spec`` overrides the derived parts."""
    if isinstance(impl, type):
        cls: Any = impl
        name = cls.name or f"{cls.__module__}.{cls.__qualname__}"
        mode = cls.mode
        scopes = tuple(cls.scopes)
        events = tuple(hook_methods(cls))
        params = getattr(cls, "Params", None)
        if params is not None and not issubclass(params, HookParams):
            raise TypeError(f"Hook {name!r}: Params must subclass HookParams")
        provides = tuple(cls.provides_context)
        artifacts = tuple(cls.provides_artifacts)
        reads_data = bool(cls.reads_data)
    else:
        attrs = dict(getattr(impl, "__hook_attrs__", {}))
        name = str(attrs.get("name") or getattr(impl, "__name__", "hook"))
        mode = attrs.get("mode", "observe")
        scopes = tuple(attrs.get("scopes", ("run",)))
        events = tuple(dict.fromkeys(getattr(impl, "__hook_events__", ())))
        params = None
        provides = tuple(attrs.get("provides_context", ()))
        artifacts = tuple(attrs.get("provides_artifacts", ()))
        reads_data = bool(attrs.get("reads_data", True))
    schema = msgspec.json.schema(params) if params is not None else {}
    if spec is not None:
        spec_events = (dict(spec.lifecycle or {}).get("events")) or []
        if spec_events:
            events = tuple(validate_event(event) for event in spec_events)
        spec_context = (dict(spec.result or {}).get("context")) or []
        if spec_context:
            provides = tuple(str(item) for item in spec_context)
        if spec.params:
            schema = dict(spec.params)
    if not events:
        raise ValueError(f"Hook {name!r} binds no events; mark methods with @on(...)")
    return HookDescription(
        name=name,
        mode=mode,
        scopes=scopes,
        events=tuple(sorted(events)),
        params_schema=schema,
        provides_context=provides,
        provides_artifacts=artifacts,
        reads_data=reads_data,
    )


def load_hook(registry_cfg: dict[str, Any], kind: str) -> tuple[Any, HookDescription]:
    """Load the registered hook ``kind`` and describe it; the entry needs only ``impl``."""
    entry = _hook_entry(registry_cfg, kind)
    impl = load_object(_object_ref(entry, kind, "impl"))
    spec_ref = entry.get("spec")
    spec = (
        RuntimeComponentSpec.from_obj(load_object(spec_ref))
        if is_object_ref(spec_ref)
        else None
    )
    return impl, describe_hook(impl, spec)


def load_hook_class(registry_cfg: dict[str, Any], kind: str) -> Any:
    return load_hook(registry_cfg, kind)[0]


def validate_hook_params(
    impl: Any, kind: str, params: dict[str, Any]
) -> dict[str, Any]:
    """Return ``params`` with the defaults of ``impl.Params`` filled in, or raise ``ValueError``."""
    struct = getattr(impl, "Params", None) if isinstance(impl, type) else None
    if struct is None:
        if params:
            name = sorted(params)[0]
            raise ValueError(f"Hook {kind!r} takes no parameters, got {name!r}")
        return {}
    fields = [field.name for field in msgspec.structs.fields(struct)]
    unknown = sorted(set(params) - set(fields))
    if unknown:
        raise ValueError(
            f"Hook {kind!r}: unknown parameter {unknown[0]!r}; expected {fields}"
        )
    try:
        instance = msgspec.convert(params, struct, strict=True)
    except msgspec.ValidationError as exc:
        found = re.search(r"\$\.(\w+)|required field `(\w+)`", str(exc))
        where = (
            f"parameter {(found.group(1) or found.group(2))!r}"
            if found
            else "parameters"
        )
        raise ValueError(f"Hook {kind!r}: {where}: {exc}") from exc
    resolved = {name: getattr(instance, name) for name in fields}
    return dict(msgspec.json.decode(msgspec.json.encode(resolved)))  # lists, not tuples


def instantiate_hook(impl: Any, params: dict[str, Any]) -> Any:
    """A hook instance for a class; a function hook is returned as it is."""
    if not isinstance(impl, type):
        return impl
    struct = getattr(impl, "Params", None)
    return impl(msgspec.convert(params, struct, strict=True) if struct else None)


def _object_ref(entry: dict[str, Any], kind: str, key: str) -> str:
    ref = entry.get(key)
    if not is_object_ref(ref):
        raise TypeError(f"Hook {kind!r} must define string {key!r} as 'module:object'")
    return str(ref)


def _hook_entry(registry_cfg: dict[str, Any], kind: str) -> dict[str, Any]:
    hooks = dict((registry_cfg or {}).get("hooks") or {})
    entry = hooks.get(kind)
    if not isinstance(entry, dict):
        raise KeyError(f"Unknown hook kind {kind!r}")
    return entry


__all__ = [
    "HookDescription",
    "describe_hook",
    "instantiate_hook",
    "load_hook",
    "load_hook_class",
    "validate_hook_params",
]
