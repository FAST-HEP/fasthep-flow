from __future__ import annotations

from pathlib import Path
from typing import Any

from hepflow.compiler.hook_bindings import hook_registry, resolve_hook_bindings
from hepflow.model.hooks import Hook, HookParams, on
from hepflow.model.plan import ExecutionPlan


def silent_hook(ctx: Any, **params: Any) -> None:
    del ctx, params


def dataset_metadata_hook(ctx: Any, **params: Any) -> dict[str, Any]:
    del params
    return {
        "dataset_metadata": {
            "hook": "after_datasets",
            "datasets": sorted((ctx.plan_context.get("datasets") or {}).keys()),
            "has_dataset_entries": "dataset_entries" in ctx.artifacts,
        }
    }


def failing_compile_hook(ctx: Any, **params: Any) -> dict[str, Any]:
    del ctx, params
    raise ValueError("compile boom")


def graph_render_hook(ctx: Any, **params: Any) -> dict[str, Any]:
    del params
    graph_d2 = ctx.artifacts.get("graph_d2")
    return {
        "graph_render": {
            "has_graph_d2_artifact": graph_d2 is not None,
            "graph_d2_exists": bool(graph_d2 and Path(graph_d2).is_file()),
        }
    }


def outdir_artifact_hook(ctx: Any, **params: Any) -> dict[str, Any]:
    """An artifact that names a file below the output directory (like a rendered graph)."""
    del params
    return {"outdir_artifact": {"svg": str(ctx.build_paths.graph_file("graph.svg"))}}


def file_counts_hook(
    ctx: Any,
    *,
    counts: dict[str, int] | None = None,
    add_per_file: bool = False,
) -> dict[str, Any]:
    """Like the curator hook: per-file entries only with ``add_per_file``.

    Records every dataset of the context it sees, so a test can tell which datasets a hook
    is given. ``counts`` maps file path to entries.
    """
    datasets = dict(ctx.plan_context.get("datasets") or {})
    return {
        "dataset_metadata": {
            "datasets": {
                name: {
                    "files": (
                        {
                            path: {"entries": (counts or {})[path]}
                            for path in record.get("files") or []
                            if path in (counts or {})
                        }
                        if add_per_file
                        else {}
                    ),
                    "total_entries": sum(
                        (counts or {}).get(path, 0)
                        for path in record.get("files") or []
                    ),
                }
                for name, record in datasets.items()
            }
        }
    }


def plain_counts_hook(ctx: Any, **params: Any) -> dict[str, Any]:
    """A hook that produces ``dataset_metadata`` but has no per-file option."""
    del params
    return {
        "dataset_metadata": {
            "datasets": {name: {} for name in ctx.plan_context["datasets"]}
        }
    }


def seen_datasets_hook(ctx: Any, **params: Any) -> dict[str, Any]:
    del params
    return {"seen_datasets": sorted(ctx.plan_context["datasets"])}


def _phase_hook(
    name: str,
    event: str,
    func: Any,
    *,
    mode: str = "augment",
    artifacts: tuple[str, ...] = (),
    params: type[HookParams] | None = None,
) -> type[Hook]:
    """A toy ``Hook`` class whose one method calls ``func(ctx, **params)`` at ``event``."""

    class _Toy(Hook):
        Params = params

        @on(event)
        def run(self, *, ctx: Any) -> Any:
            options = (
                {
                    field: getattr(self.params, field)
                    for field in self.params.__struct_fields__
                }
                if self.params is not None
                else {}
            )
            return func(ctx, **options)

    _Toy.name = name
    _Toy.mode = mode  # type: ignore[assignment]
    _Toy.scopes = ("dataset", "run")
    _Toy.provides_artifacts = artifacts
    _Toy.__name__ = _Toy.__qualname__ = "".join(p.title() for p in name.split("."))
    return _Toy


class FileCountsParams(HookParams):
    counts: dict[str, int] | None = None
    add_per_file: bool = False


def _call(name: str) -> Any:
    """Resolve ``name`` in this module at call time, so tests can monkeypatch it."""

    def call(ctx: Any, **kwargs: Any) -> Any:
        return globals()[name](ctx, **kwargs)

    return call


DatasetMetadata = _phase_hook(
    "toy.dataset_metadata", "compile.after_datasets", _call("dataset_metadata_hook")
)
Silent = _phase_hook("toy.silent", "compile.after_datasets", _call("silent_hook"))
Failing = _phase_hook(
    "toy.fail", "compile.after_datasets", _call("failing_compile_hook")
)
FailingAfterCompile = _phase_hook(
    "toy.fail_after_compile", "compile.after_compile", _call("failing_compile_hook")
)
GraphRender = _phase_hook(
    "toy.graph_render",
    "compile.after_compile",
    _call("graph_render_hook"),
    mode="observe",
)
OutdirArtifact = _phase_hook(
    "toy.outdir_artifact", "compile.after_compile", _call("outdir_artifact_hook")
)
SeenDatasets = _phase_hook(
    "toy.seen_datasets", "compile.after_compile", _call("seen_datasets_hook")
)
FileCounts = _phase_hook(
    "toy.file_counts",
    "compile.after_datasets",
    _call("file_counts_hook"),
    artifacts=("dataset_metadata",),
    params=FileCountsParams,
)
PlainCounts = _phase_hook(
    "toy.plain_counts",
    "compile.after_datasets",
    _call("plain_counts_hook"),
    artifacts=("dataset_metadata",),
)

HOOKS = "tests.toy_components.compile_hooks"


class CanonicaliseParams(HookParams):
    tag: str = "x"


class Canonicalise(Hook):
    """A ``compile.node`` hook: sets the node's ``plain`` parameter and records the tag."""

    name = "toy.canonicalise"
    mode = "modify"
    scopes = ("node",)
    Params = CanonicaliseParams

    @on("compile.node")
    def canonicalise(self, *, node: Any, spec: Any, context: Any) -> dict[str, Any]:
        del spec, context
        node.params["plain"] = [self.params.tag]
        return {"tag": self.params.tag}


class ReadProducerParams(HookParams):
    stage: str


class ReadProducer(Hook):
    """A ``compile.node`` hook that copies a parameter of its producer, which has already run."""

    name = "toy.read_producer"
    mode = "modify"
    scopes = ("node",)
    Params = ReadProducerParams

    @on("compile.node")
    def read(self, *, node: Any, spec: Any, context: Any) -> dict[str, Any]:
        del spec
        producer = context.graph_nodes[f"stage.{self.params.stage}"]
        node.params["plain"] = list(producer.params["plain"])
        return {"from": producer.id}


TOY_KINDS = {
    "toy.read_producer": "ReadProducer",
    "toy.canonicalise": "Canonicalise",
    "toy.dataset_metadata": "DatasetMetadata",
    "toy.silent": "Silent",
    "toy.fail": "Failing",
    "toy.fail_after_compile": "FailingAfterCompile",
    "toy.graph_render": "GraphRender",
    "toy.outdir_artifact": "OutdirArtifact",
    "toy.seen_datasets": "SeenDatasets",
    "toy.file_counts": "FileCounts",
    "toy.plain_counts": "PlainCounts",
}


def toy_hook_registry() -> dict[str, Any]:
    """Registry ``hooks`` entries (``impl`` only) for every toy compile hook."""
    return {
        "hooks": {kind: {"impl": f"{HOOKS}:{name}"} for kind, name in TOY_KINDS.items()}
    }


def toy_plan(*bindings: dict[str, Any], **plan_kwargs: Any) -> ExecutionPlan:
    """A plan whose ``hooks`` are the resolved ``bindings`` over the toy registry."""
    registry = toy_hook_registry()
    plan = ExecutionPlan(registry=registry, **plan_kwargs)
    plan.hooks = resolve_hook_bindings(
        list(bindings), registry_cfg=hook_registry(registry), node_ids=[]
    )
    return plan
