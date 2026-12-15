from __future__ import annotations

import fnmatch
from typing import Any

from hepflow.compiler.hooks.model import CompileHookResult, ParamCompileHookContext
from hepflow.model.hooks import Hook, HookParams, on


class ExpandFieldGlobParams(HookParams):
    against: str = ""


class ExpandFieldGlob(Hook):
    """Expand field glob patterns against the fields of the input stream."""

    name = "flow.expand_field_glob"
    mode = "modify"
    scopes = ("node",)
    Params = ExpandFieldGlobParams

    @on("compile.param")
    def apply(
        self,
        *,
        value: Any,
        context: ParamCompileHookContext,
        param_name: str,
        spec_name: str,
    ) -> CompileHookResult:
        return expand_field_glob(
            value=value,
            against=self.params.against,
            context=context,
            param_name=param_name,
            spec_name=spec_name,
        )


def expand_field_glob(
    *,
    value: Any,
    against: str,
    context: ParamCompileHookContext,
    param_name: str = "value",
    spec_name: str = "component",
) -> CompileHookResult:
    if against != "input.stream":
        raise ValueError(
            "flow.expand_field_glob currently supports against='input.stream'"
        )
    patterns = _string_list_param(
        value,
        param_name=param_name,
        spec_name=spec_name,
    )
    expanded, unmatched = _expand_field_glob_patterns(
        patterns,
        available_fields=list(context.input_stream_fields),
    )
    return CompileHookResult(
        value=expanded,
        provenance={
            "hook": "flow.expand_field_glob",
            "against": against,
            "input": patterns,
            "output": expanded,
            "unmatched": unmatched,
        },
    )


def _expand_field_glob_patterns(
    patterns: list[str],
    *,
    available_fields: list[str],
) -> tuple[list[str], list[str]]:
    expanded: list[str] = []
    seen: set[str] = set()
    unmatched: list[str] = []
    for pattern in patterns:
        if not _has_glob_syntax(pattern):
            if pattern not in seen:
                expanded.append(pattern)
                seen.add(pattern)
            continue
        matches = [
            field for field in available_fields if fnmatch.fnmatchcase(field, pattern)
        ]
        if not matches:
            unmatched.append(pattern)
            continue
        for field in matches:
            if field in seen:
                continue
            expanded.append(field)
            seen.add(field)
    return expanded, unmatched


def _has_glob_syntax(value: str) -> bool:
    return any(char in value for char in "*?[")


def _string_list_param(value: Any, *, param_name: str, spec_name: str) -> list[str]:
    if isinstance(value, str):
        values = [value]
    elif isinstance(value, list):
        values = value
    else:
        raise TypeError(
            f"{spec_name} parameter {param_name!r} must be a list of strings"
        )
    if not all(isinstance(item, str) and item.strip() for item in values):
        raise ValueError(
            f"{spec_name} parameter {param_name!r} contains an invalid field"
        )
    return [str(item).strip() for item in values]
