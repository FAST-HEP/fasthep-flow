from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from hepflow.build_layout import BuildPaths

#: Where a compile hook binding runs: once for the plan, or for each dataset unit.
HookScope = Literal["run", "dataset"]


@dataclass(slots=True)
class CompileHookContext:
    normalized: dict[str, Any]
    plan_context: dict[str, Any]
    build_paths: BuildPaths
    artifacts: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True, frozen=True)
class ParamCompileHookContext:
    input_stream_fields: tuple[str, ...] = ()
    workflow_dir: str | None = None
    project_root: str | None = None
    #: Every node of the lowered graph by id, for a node hook that reads its producer; hooks
    #: change only the node they are called for.
    graph_nodes: Mapping[str, Any] = field(default_factory=dict)


@dataclass(slots=True, frozen=True)
class CompileHookResult:
    value: Any
    provenance: dict[str, Any]
