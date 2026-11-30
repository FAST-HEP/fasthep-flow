from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import networkx as nx
from fasthep_toolbench.misc import file_fingerprint

from hepflow.backends.loaders import backend_build_directories
from hepflow.build_layout import BuildPaths, compile_dir, ensure_build_layout
from hepflow.compiler.bundle import read_invocation
from hepflow.compiler.compile_hooks import run_compile_hooks
from hepflow.compiler.graph_artifacts import (
    lowered_graph_to_json,
    write_graph_artifacts,
)
from hepflow.compiler.hooks.registry import HookScope
from hepflow.compiler.inputs_manifest import (
    MANIFEST_NAME,
    InputCollector,
    mapping_file_inputs,
    write_inputs_manifest,
)
from hepflow.compiler.normalized_view import NormalizedView
from hepflow.compiler.per_dataset import per_dataset_enabled
from hepflow.compiler.snapshot import clear_snapshot, write_snapshot
from hepflow.model.plan import ExecutionPlan
from hepflow.model.worker_environment import worker_environment_plan_from_execution
from hepflow.utils import write_json, write_yaml


def write_plan_artifacts(
    *,
    plan: ExecutionPlan,
    graph: nx.DiGraph,
    outdir: str | Path,
    normalized: dict[str, Any],
    chunk_size: int | None = None,
    snapshot: bool = False,
    dataset: str | None = None,
    invocation: Mapping[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Save one compiled plan and its artifacts before running render hooks.

    In per-dataset mode the shared files and one unit per dataset are written instead
    (:mod:`hepflow.compiler.unit_artifacts`): the selected ``dataset``, or every dataset.

    Returns one record per compile hook that ran, in run order (``after_datasets``
    hooks first, then ``after_compile``), with artifact paths and sha256 hashes.
    The inputs manifest is written last, because it lists ``software.json``, the hook
    records and the hash of ``plan.yaml``. ``chunk_size`` is recorded in its invocation.
    ``snapshot=True`` also copies the recorded source files into ``compile/inputs`` (see
    :mod:`hepflow.compiler.snapshot`).
    """
    if per_dataset_enabled(plan.execution):
        from hepflow.compiler.unit_artifacts import (  # noqa: PLC0415
            write_dataset_unit_artifacts,
        )

        names = [str(name) for name in plan.context.get("dataset_names") or []]
        return write_dataset_unit_artifacts(
            plan=plan,
            graph=graph,
            outdir=outdir,
            normalized=normalized,
            datasets=[dataset] if dataset is not None else names,
            chunk_size=chunk_size,
            snapshot=snapshot,
            invocation=invocation,
        )
    paths = BuildPaths.from_plan(plan, outdir=outdir)
    # A manifest left by an earlier compile must not survive a compile that fails before
    # the new one is written: it would describe another plan.
    paths.compile_file(MANIFEST_NAME).unlink(missing_ok=True)
    clear_snapshot(paths.compile_dir())
    ensure_build_layout(
        paths.root,
        variation=paths.variation,
        backend_directories=backend_build_directories(
            plan.registry, plan.execution, provenance=plan.provenance,
        ),
    )
    write_yaml(normalized, str(paths.compile_file("normalized.yaml")))
    records = write_compile_artifacts(
        plan=plan, graph=graph, outdir=paths.root, normalized=normalized,
    )
    graph_artifacts = write_graph_artifacts(graph, paths.graph_dir())
    plan_file = paths.compile_file("plan.yaml")
    write_yaml(plan.to_dict(), str(plan_file))
    records.extend(
        write_compile_hook_artifacts(
            plan=plan,
            normalized=normalized,
            build_paths=paths,
            artifacts={**graph_artifacts, "plan": str(plan_file)},
            when="after_compile",
        )
    )
    write_bundle_manifest(
        plan=plan,
        normalized=normalized,
        build_paths=paths,
        records=records,
        chunk_size=chunk_size,
        snapshot=snapshot,
    )
    return records


def write_bundle_manifest(
    *,
    plan: ExecutionPlan,
    normalized: dict[str, Any],
    build_paths: BuildPaths,
    records: list[dict[str, Any]],
    chunk_size: int | None,
    snapshot: bool = False,
    directory: Path | None = None,
) -> Path:
    """Write ``inputs.manifest.yaml`` (version 2) into the plan's compile directory.

    ``directory`` replaces that directory (a dataset unit); ``plan.yaml`` is still the
    shared plan of the compile directory.

    ``invocation.yaml`` is read from the base compile directory, which a systematics
    compile shares between its variation directories; ``software.json`` is listed only
    when a hook of this compile produced it. With ``snapshot`` the source files are copied
    into ``inputs/`` next to the manifest first, and the rows record what was copied.
    """
    view = NormalizedView.from_mapping(normalized)
    provenance = dict(view.provenance or {})
    collector = InputCollector.from_rows(provenance.get("inputs") or [])
    collector.extend(mapping_file_inputs(plan))
    target = directory or build_paths.compile_dir()
    invocation = {
        **read_invocation(directory or compile_dir(build_paths.root)),
        "chunk_size": chunk_size,
    }
    produced = {name for record in records for name in record["artifacts"]}
    root = provenance.get("root") or view.project_root
    copied = (
        write_snapshot(target, collector.rows(), root)
        if snapshot
        else None
    )
    return write_inputs_manifest(
        target,
        root=root,
        inputs=collector.entries(),
        copied=copied,
        software=(
            target / "software.json"
            if "software" in produced
            else None
        ),
        invocation=invocation,
        hooks=records,
        plan=build_paths.compile_file("plan.yaml"),
    )


def write_compile_artifacts(
    *,
    plan: ExecutionPlan,
    graph: nx.DiGraph,
    outdir: str | Path,
    normalized: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Write compile artifacts; return the ``after_datasets`` hook records."""
    out_path = Path(outdir)
    build_paths = BuildPaths.from_plan(plan, outdir=out_path)
    compile_path = build_paths.compile_dir()
    write_yaml(lowered_graph_to_json(graph), str(compile_path / "analysis.ir.yaml"))
    write_yaml(plan.data_flow, str(compile_path / "deps.yaml"))
    dataset_entries = write_dataset_entries(
        compile_path, plan.context.get("datasets") or {}
    )
    artifacts: dict[str, Any] = {"dataset_entries": dataset_entries}
    records = write_compile_hook_artifacts(
        plan=plan,
        normalized=normalized,
        build_paths=build_paths,
        artifacts=artifacts,
        when="after_datasets",
    )
    write_compile_report(
        compile_path,
        plan=plan,
        partitions=len(plan.partitions),
        datasets=sorted((plan.context.get("datasets") or {}).keys()),
    )
    write_worker_environment_artifact(plan=plan, compile_path=compile_path)
    write_render_artifacts(plan=plan, outdir=out_path, variation=build_paths.variation)
    return records


def write_compile_hook_artifacts(
    *,
    plan: ExecutionPlan,
    normalized: dict[str, Any] | None,
    build_paths: BuildPaths,
    artifacts: dict[str, Any],
    when: str,
    directory: Path | None = None,
    scope: HookScope | None = None,
) -> list[dict[str, Any]]:
    """Run one phase of compile hooks, write their artifacts, return the records.

    The artifacts go to ``directory``, by default the compile directory. ``scope`` limits the
    run to the hooks of that scope.

    Each record lists its artifacts as ``{name: {"path": ..., "sha256": ...}}``
    with the hash taken from the written file.
    """
    raw_records: list[dict[str, Any]] = []
    hook_artifacts = run_compile_hooks(
        plan=plan,
        normalized=normalized,
        build_paths=build_paths,
        artifacts=artifacts,
        when=when,
        records=raw_records,
        scope=scope,
    )
    compile_path = directory or build_paths.compile_dir()
    hashes: dict[str, dict[str, str]] = {}
    for name, payload in hook_artifacts.items():
        path = compile_path / f"{name}.json"
        write_json(payload, path)
        sha256, _size = file_fingerprint(path)
        hashes[name] = {"path": path.name, "sha256": sha256}
    return [
        {**record, "artifacts": {name: hashes[name] for name in record["artifacts"]}}
        for record in raw_records
    ]


def dataset_entries_artifact(datasets: Mapping[str, Any]) -> dict[str, Any]:
    """Public dataset-entry metadata, without placeholder null values."""
    return {
        str(name): {
            key: item for key, item in dict(dataset or {}).items() if item is not None
        }
        for name, dataset in dict(datasets or {}).items()
    }


def write_dataset_entries(
    directory: Path, datasets: Mapping[str, Any]
) -> dict[str, Any]:
    """Write ``dataset_entries.json`` of ``datasets`` into ``directory``; return its content."""
    entries = dataset_entries_artifact(datasets)
    write_json(entries, directory / "dataset_entries.json")
    return entries


def write_compile_report(
    directory: Path, *, plan: ExecutionPlan, partitions: int, datasets: list[str]
) -> None:
    """Write ``report.compile.yaml``: the counts a compile reports for ``datasets``."""
    write_yaml(
        {
            "nodes": len(plan.nodes),
            "partitions": partitions,
            "datasets": datasets,
            "registry_sections": sorted(plan.registry.keys()),
        },
        str(directory / "report.compile.yaml"),
    )


def write_worker_environment_artifact(
    *,
    plan: ExecutionPlan,
    compile_path: Path,
) -> None:
    spec = worker_environment_plan_from_execution(plan.execution)
    if spec is None:
        return
    write_json(spec.to_dict(), compile_path / "worker_environment.json")


def write_render_artifacts(
    *,
    plan: ExecutionPlan,
    outdir: str | Path,
    variation: str | None = None,
) -> None:
    paths = BuildPaths(root=Path(outdir), variation=variation)
    specs_dir = paths.render_specs_dir()
    specs_dir.mkdir(parents=True, exist_ok=True)
    render_specs: list[dict[str, Any]] = []
    for node in plan.nodes:
        if node.role != "sink":
            continue
        spec = dict(node.params.get("spec") or {})
        if not spec:
            continue
        item = {
            "node_id": node.id,
            "impl": node.impl,
            "out": node.params.get("out"),
            "spec": spec,
        }
        render_specs.append(item)
        safe_node_id = node.id.replace(".", "_").replace("/", "_")
        write_yaml(item, str(paths.render_spec(f"{safe_node_id}.yaml")))

    report_path = paths.render_dir() / "report.render.json"
    if variation:
        report_path = paths.render_spec("report.render.json")
    write_json({"renders": render_specs}, report_path)
