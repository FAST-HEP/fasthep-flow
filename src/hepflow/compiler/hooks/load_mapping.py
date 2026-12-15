from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import msgspec
import yaml

from hepflow.compiler.hooks.model import CompileHookResult, ParamCompileHookContext
from hepflow.compiler.input_paths import resolve_input_path
from hepflow.model.hooks import Hook, HookParams, on


class LoadMappingParams(HookParams):
    formats: list[str] = msgspec.field(default_factory=list)


class LoadMapping(Hook):
    """Load a mapping from a YAML or JSON file the parameter names."""

    name = "flow.load_mapping"
    mode = "modify"
    scopes = ("node",)
    Params = LoadMappingParams

    @on("compile.param")
    def apply(
        self, *, value: Any, context: ParamCompileHookContext, **_: Any
    ) -> CompileHookResult:
        return load_mapping(value=value, formats=self.params.formats, context=context)


def load_mapping(
    *,
    value: Any,
    formats: list[str],
    context: ParamCompileHookContext,
) -> CompileHookResult:
    if isinstance(value, dict):
        return CompileHookResult(
            value=dict(value),
            provenance={
                "hook": "flow.load_mapping",
                "input_kind": "mapping",
                "output_kind": "mapping",
            },
        )
    if not isinstance(value, str):
        raise TypeError(
            f"flow.load_mapping expected mapping or file path string, "
            f"got {type(value).__name__}"
        )

    source = value.strip()
    if not source:
        raise ValueError("flow.load_mapping file path is empty")

    declared_path = Path(source).expanduser()
    if declared_path.is_absolute():
        if not declared_path.exists():
            raise FileNotFoundError(
                f"flow.load_mapping file not found: {declared_path}"
            )
        root = Path(
            context.project_root or context.workflow_dir or declared_path.parent
        )
        entry_dir = None
    else:
        base = context.project_root or context.workflow_dir
        if base is None:
            raise ValueError(
                "flow.load_mapping cannot resolve relative path without project_root "
                "or workflow_dir"
            )
        root = Path(base)
        entry_dir = (
            Path(context.workflow_dir)
            if context.project_root and context.workflow_dir
            else None
        )
    try:
        resolved = resolve_input_path(
            source, role="flow.load_mapping", root=root, entry_dir=entry_dir
        )
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"flow.load_mapping file not found: {source}") from exc
    if resolved.origin == "uri":
        raise ValueError(
            f"flow.load_mapping reads local files; {source!r} is a URI "
            "(fetch it first and give the local path)"
        )
    path = Path(resolved.resolved)
    if path.is_dir():
        raise ValueError(
            f"flow.load_mapping expected a file, but {source!r} is a directory"
        )

    suffix = path.suffix.lower().lstrip(".")
    declared = _declared_formats(formats)
    if suffix not in declared:
        raise ValueError(
            f"flow.load_mapping unsupported file format for {source!r}; "
            f"expected one of {sorted(declared)}"
        )

    text = path.read_text(encoding="utf-8")

    try:
        loaded = json.loads(text) if suffix == "json" else yaml.safe_load(text)
    except json.JSONDecodeError as exc:
        raise ValueError(f"flow.load_mapping cannot parse JSON {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ValueError(f"flow.load_mapping cannot parse YAML {path}: {exc}") from exc

    return CompileHookResult(
        value=loaded,
        provenance={
            "hook": "flow.load_mapping",
            "input": source,
            "format": suffix,
            "resolved_path": resolved.resolved,
            "origin": resolved.origin,
            "sha256": resolved.sha256,
            "size": resolved.size,
            "output_kind": "mapping"
            if isinstance(loaded, dict)
            else type(loaded).__name__,
        },
    )


def _declared_formats(raw: list[str]) -> set[str]:
    if not raw:
        raise ValueError("flow.load_mapping requires non-empty formats list")
    formats = {str(item).lower().lstrip(".") for item in raw if str(item).strip()}
    if not formats:
        raise ValueError("flow.load_mapping requires non-empty formats list")
    return formats
