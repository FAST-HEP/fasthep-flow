from __future__ import annotations

from typing import Any

from hepflow.compiler._validate import ensure_mapping
from hepflow.registry.refs import is_object_ref

_REF_SECTIONS: dict[str, tuple[str, tuple[tuple[str, bool], ...]]] = {
    "sinks": (" with 'spec' and 'impl'", (("spec", True), ("impl", True))),
    "sources": (" with 'spec' and 'impl'", (("spec", True), ("impl", True))),
    "transforms": (" with 'spec' and 'impl'", (("spec", True), ("impl", True))),
    "observers": (" with 'spec' and 'impl'", (("spec", True), ("impl", True))),
    "render": (" with 'spec' and 'impl'", (("spec", True), ("impl", True))),
    "progress_sinks": (" with 'impl'", (("impl", True),)),
    "backends": (" with 'impl'", (("impl", True), ("spec", False))),
    "hooks": (" with 'spec' and 'impl'", (("spec", True), ("impl", True))),
}


_REGISTRY_CHECK_ORDER = (
    "functions",
    "constants",
    "sinks",
    "sources",
    "transforms",
    "observers",
    "render",
    "progress_sinks",
    "compile_hooks",
    "resource_kinds",
    "report_templates",
    "backends",
    "hooks",
)


_REGISTRY_SECTIONS = (
    "functions",
    "constants",
    "sinks",
    "sources",
    "transforms",
    "observers",
    "backends",
    "hooks",
    "compile_hooks",
    "render",
    "progress_sinks",
    "report_templates",
    "resource_kinds",
)


def normalize_registry(raw: dict[str, Any] | None) -> dict[str, Any]:
    raw = ensure_mapping(raw or {}, "registry")
    sections = {
        name: ensure_mapping(raw.get(name) or {}, f"registry.{name}")
        for name in _REGISTRY_SECTIONS
    }

    for name in _REGISTRY_CHECK_ORDER:
        group_name = f"registry.{name}"
        group = sections[name]
        for key, entry in group.items():
            if not isinstance(key, str) or not key.strip():
                raise ValueError(f"{group_name} keys must be non-empty strings")
            where = f"{group_name}[{key!r}]"
            if name in ("functions", "constants"):
                if not is_object_ref(entry):
                    raise ValueError(f"{where} must be 'module:object'")
            elif name in _REF_SECTIONS:
                what, refs = _REF_SECTIONS[name]
                if not isinstance(entry, dict):
                    raise ValueError(f"{where} must be a mapping{what}")
                for field, required in refs:
                    value = entry.get(field)
                    if (required or value is not None) and not is_object_ref(value):
                        raise ValueError(f"{where}.{field} must be 'module:object'")
            else:
                _check_special_registry_entry(name, where, entry)

    out: dict[str, Any] = {}
    for name in _REGISTRY_SECTIONS:
        group = sections[name]
        if name in ("functions", "constants"):
            out[name] = dict(group)
        elif name == "resource_kinds":
            out[name] = {
                k: {**v, "path_fields": [str(f).strip() for f in v["path_fields"]]}
                for k, v in group.items()
            }
        else:
            out[name] = {k: dict(v) for k, v in group.items()}
    return out


def _check_special_registry_entry(section: str, where: str, entry: Any) -> None:
    """The three sections whose entries are not plain reference mappings."""
    if not isinstance(entry, dict):
        what = " with 'impl'" if section == "compile_hooks" else ""
        raise ValueError(f"{where} must be a mapping{what}")
    if section == "compile_hooks":
        if entry.get("enabled") is False:
            # A switched-off hook needs no spec or impl: a workflow can disable a profile's hook.
            return
        if not is_object_ref(entry.get("impl")):
            raise ValueError(f"{where}.impl must be 'module:object'")
        if entry.get("kind") == "parameter":
            return
        if not is_object_ref(entry.get("spec")):
            raise ValueError(f"{where}.spec must be 'module:object'")
    elif section == "resource_kinds":
        path_fields = entry.get("path_fields")
        if not isinstance(path_fields, list) or not all(
            isinstance(item, str) and item.strip() for item in path_fields
        ):
            raise ValueError(f"{where}.path_fields must be a list of strings")
    else:  # report_templates
        path = entry.get("path")
        if not isinstance(path, str) or not path.strip():
            raise ValueError(f"{where}.path must be a non-empty string")
