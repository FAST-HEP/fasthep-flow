from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from hepflow.utils import write_yaml


@dataclass(frozen=True, slots=True)
class BuildPaths:
    """
    Locations below a build root.

    ``files_root`` optionally moves the ``files`` artifact family (writer
    outputs such as skim ROOT files) out of ``<root>/artifacts/files``, for
    example into a worker's job directory when a backend delivers the files
    itself. A relative ``files_root`` is resolved against the working directory
    of the process that writes. Everything else stays below ``root``.

    ``run_dir`` is the record directory of one partition run in per-dataset mode
    (:meth:`partition_run_dir`): provenance, writer manifests and the run summary go
    there, so concurrent partition jobs of one out-dir never share a record file.
    """

    root: Path
    variation: str | None = None
    files_root: Path | None = None
    run_dir: Path | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "root", build_root(self.root))
        if isinstance(self.variation, str):
            variation = self.variation.strip() or None
            object.__setattr__(self, "variation", variation)
        if self.files_root is not None:
            files_root = Path(self.files_root)
            object.__setattr__(
                self, "files_root", files_root if str(files_root) else None
            )

    @classmethod
    def from_ctx(cls, ctx: Mapping[str, Any] | None) -> BuildPaths:
        context = dict(ctx or {})
        files_root = artifact_root_from_context(context)
        existing = context.get("build_paths")
        if isinstance(existing, BuildPaths):
            if files_root is not None and existing.files_root is None:
                return replace(existing, files_root=files_root)
            return existing
        return cls(
            root=Path(str(context.get("outdir") or ".")),
            variation=output_variation_from_context(context),
            files_root=files_root,
        )

    @classmethod
    def from_plan(cls, plan: Any, *, outdir: str | Path) -> BuildPaths:
        return cls(
            root=Path(outdir),
            variation=output_variation_from_context(getattr(plan, "context", {}) or {}),
        )

    def artifact_dir(self, kind: str) -> Path:
        if kind == "files" and self.files_root is not None:
            return self.files_root
        return self.artifacts_root() / kind

    def artifacts_root(self) -> Path:
        path = self.root / "artifacts"
        if self.variation:
            path = path / self.variation
        return path

    def artifact(self, kind: str, filename: str | Path) -> Path:
        return self.artifact_dir(kind) / filename

    def writer_output_path(
        self,
        template: str,
        *,
        when: str,
        values: Mapping[str, str],
        partitioned: bool = True,
    ) -> Path:
        """
        Where a writer sink's ``path`` template puts its file.

        ``values`` fills the tokens ``{dataset}``, ``{part}``, ``{partition_id}`` and
        ``{node_id}``; a template that uses any of them is used as written. Otherwise a
        ``partition_end`` writer of a partition (``partitioned``) gets
        ``<stem>/<dataset>/<part><suffix>``. A relative result is placed in the ``files``
        family. The compiler passes the token names themselves as values to claim the path
        before any partition exists, so the claim and the file cannot drift apart.
        """
        path = Path(template)
        if any("{" + key + "}" in template for key in values):
            path = Path(template.format(**values))
        elif when == "partition_end" and partitioned:
            path = (
                path.with_suffix("")
                / str(values["dataset"])
                / (str(values["part"]) + path.suffix)
            )
        return path if path.is_absolute() else self.artifact("files", path)

    def render_output_path(self, out: str | Path, *, op: str | None) -> Path:
        """Where a render sink writes ``out``: ``.png`` without a suffix, family by ``op``."""
        path = Path(out)
        if not path.suffix:
            path = path.with_suffix(".png")
        if path.is_absolute():
            return path
        family = "tables" if op == "hep.render.cutflow_csv" else "plots"
        return self.artifact(family, path)

    def provenance_dir(self) -> Path:
        if self.run_dir is not None:
            return self.run_dir / "provenance"
        return self.artifact_dir("provenance")

    def writer_manifest_dir(self, name: str) -> Path:
        if self.run_dir is not None:
            return self.run_dir / "writers" / name
        return self.artifact_dir("files") / name

    def run_root(self, dataset: str) -> Path:
        """``runs/[<variation>/]<dataset>``: binding and one directory per partition."""
        _check_dataset_name(dataset)
        path = self.root / "runs"
        if self.variation:
            path = path / self.variation
        return path / dataset

    def binding_file(self, dataset: str) -> Path:
        return self.run_root(dataset) / "binding.json"

    def partition_run_dir(self, dataset: str, number: int | str) -> Path:
        return self.run_root(dataset) / str(number)

    def attempts_dir(self, dataset: str, number: int | str) -> Path:
        return self.partition_run_dir(dataset, number) / "attempts"

    def provenance_records_dir(self) -> Path:
        return self.provenance_dir() / "records"

    def provenance_manifest(self) -> Path:
        return self.provenance_dir() / "manifest.json"

    def provenance_execution(self) -> Path:
        return self.provenance_dir() / "execution.json"

    def report_dir(self, kind: str | None = None) -> Path:
        path = self.root / "reports"
        if self.variation:
            path = path / self.variation
        if kind:
            path = path / kind
        return path

    def report(self, kind: str, filename: str | Path) -> Path:
        return self.report_dir(kind) / filename

    def render_dir(self) -> Path:
        return self.root / "render"

    def render_specs_dir(self) -> Path:
        path = self.render_dir() / "specs"
        if self.variation:
            path = path / self.variation
        return path

    def render_spec(self, filename: str | Path) -> Path:
        return self.render_specs_dir() / filename

    def debug_dir(self, kind: str | None = None) -> Path:
        path = self.root / "debug"
        if self.variation:
            path = path / self.variation
        if kind:
            path = path / kind
        return path

    def debug(self, kind: str, filename: str | Path) -> Path:
        return self.debug_dir(kind) / filename

    def execution_dir(self, kind: str | None = None) -> Path:
        path = self.root / "execution"
        if self.variation:
            path = path / self.variation
        if kind:
            path = path / kind
        return path

    def worker_environments_dir(self) -> Path:
        return self.execution_dir("worker-environments")

    def staging_dir(self) -> Path:
        return self.execution_dir("staging")

    def execution_backend_dir(self, backend: str, *parts: str | Path) -> Path:
        path = self.execution_dir(backend)
        for part in parts:
            path = path / part
        return path

    def build_dir(self, relative_path: str | Path) -> Path:
        return self.root / validate_build_relative_path(relative_path)

    def compile_dir(self) -> Path:
        path = self.root / "compile"
        return path / self.variation if self.variation else path

    def compile_file(self, filename: str | Path) -> Path:
        return self.compile_dir() / filename

    def graph_dir(self) -> Path:
        path = self.root / "graph"
        return path / self.variation if self.variation else path

    def graph_file(self, filename: str | Path) -> Path:
        return self.graph_dir() / filename

    def relative_to_root(self, path: str | Path) -> Path:
        return Path(path).relative_to(self.root)

    def run_summary(self) -> Path:
        if self.run_dir is not None:
            return self.run_dir / "run_summary.yaml"
        if self.variation:
            return self.report_dir() / "run_summary.yaml"
        return self.root / "run_summary.yaml"


def _check_dataset_name(dataset: str) -> None:
    if not dataset or dataset in {".", ".."} or "/" in dataset or "\\" in dataset:
        raise ValueError(f"Dataset name {dataset!r} cannot name a run directory")


def partition_output_roots(plan: Any) -> list[str]:
    """
    Names of the top-level entries below the ``files`` root that the plan's
    partition writers create, for example the dataset names for a writer path
    ``{dataset}/{part}.root``. See ``compiler.output_claims.partition_writer_roots``.
    """

    from hepflow.compiler.output_claims import (  # noqa: PLC0415
        partition_writer_roots,
    )

    return partition_writer_roots(plan)


def artifact_root_from_context(context: Mapping[str, Any] | None) -> Path | None:
    """
    Return the run-level ``artifact_root`` context entry, if set.

    A backend that delivers writer outputs itself sets it to a directory local to
    the process that writes (for example ``.`` for a job directory); the ``files``
    family is then written below it. A sink sees its own, narrower ``artifact_root``
    (see ``runtime.handlers.allocate_artifact_root``), never this base.
    """

    if context is None:
        return None
    value = context.get("artifact_root")
    if isinstance(value, Path):
        return value
    if isinstance(value, str) and value.strip():
        return Path(value.strip())
    return None


def output_variation_from_context(context: Mapping[str, Any] | None) -> str | None:
    if context is None:
        return None
    existing = context.get("build_paths")
    if isinstance(existing, BuildPaths):
        return existing.variation
    variation = context.get("variation")
    if not isinstance(variation, Mapping):
        return None
    name = variation.get("name")
    if not isinstance(name, str) or not name.strip():
        return None
    return name.strip()


def build_root(path: str | Path) -> Path:
    candidate = Path(path)
    if candidate.name in {
        "compile",
        "graph",
        "render",
        "reports",
        "debug",
        "execution",
    }:
        return candidate.parent
    return candidate


def compile_dir(root: str | Path) -> Path:
    return BuildPaths(root=Path(root)).compile_dir()


def graph_dir(root: str | Path) -> Path:
    return BuildPaths(root=Path(root)).graph_dir()


def render_dir(root: str | Path) -> Path:
    return BuildPaths(root=Path(root)).render_dir()


def render_specs_dir(root: str | Path, *, variation: str | None = None) -> Path:
    return BuildPaths(root=Path(root), variation=variation).render_specs_dir()


def debug_dir(root: str | Path, *, variation: str | None = None) -> Path:
    return BuildPaths(root=Path(root), variation=variation).debug_dir()


def artifacts_dir(root: str | Path) -> Path:
    return build_root(root) / "artifacts"


def artifact_family_dir(
    root: str | Path,
    family: str,
    *,
    variation: str | None = None,
) -> Path:
    return BuildPaths(root=Path(root), variation=variation).artifact_dir(family)


def cutflows_dir(root: str | Path, *, variation: str | None = None) -> Path:
    return artifact_family_dir(root, "cutflows", variation=variation)


def plan_path(root: str | Path) -> Path:
    return BuildPaths(root=Path(root)).compile_file("plan.yaml")


def normalized_path(root: str | Path) -> Path:
    return BuildPaths(root=Path(root)).compile_file("normalized.yaml")


def write_run_summary(
    root: str | Path,
    summary: dict[str, Any],
    *,
    variation_name: str | None = None,
) -> None:
    paths = BuildPaths(root=Path(root), variation=variation_name)
    paths.run_summary().parent.mkdir(parents=True, exist_ok=True)
    write_yaml(deepcopy(summary), str(paths.run_summary()))


def ensure_build_layout(
    root: str | Path,
    *,
    variation: str | None = None,
    backend_directories: Any = (),
) -> None:
    paths = BuildPaths(root=Path(root), variation=variation)
    base_paths = [
        paths.artifact_dir("plots"),
        paths.artifact_dir("histograms"),
        paths.artifact_dir("cutflows"),
        paths.artifact_dir("tables"),
        paths.artifact_dir("files"),
        paths.provenance_records_dir(),
        paths.compile_dir(),
        paths.graph_dir(),
        paths.render_specs_dir(),
        paths.report_dir("schema"),
        paths.report_dir("diagnostics"),
        paths.report_dir("provenance"),
        paths.worker_environments_dir(),
        paths.staging_dir(),
        paths.debug_dir("performance"),
        paths.debug_dir("logs"),
    ]
    for path in [
        *base_paths,
        *backend_declared_build_paths(paths, backend_directories),
    ]:
        path.mkdir(parents=True, exist_ok=True)


def backend_declared_build_paths(
    paths: BuildPaths,
    backend_directories: Any,
) -> list[Path]:
    return [
        paths.build_dir(relative_path)
        for relative_path in tuple(backend_directories or ())
    ]


def validate_build_relative_path(path: str | Path) -> Path:
    relative_path = Path(path)
    if relative_path.is_absolute():
        raise ValueError(
            f"Backend build directory must be relative to the build root: {path!r}"
        )
    if any(part in {"", ".", ".."} for part in relative_path.parts):
        raise ValueError(
            f"Backend build directory must not contain traversal: {path!r}"
        )
    if not relative_path.parts:
        raise ValueError("Backend build directory must not be empty")
    return relative_path


def resolve_plan_path(path: str | Path) -> Path:
    candidate = Path(path)
    if candidate.exists():
        return candidate
    if candidate.name == "plan.yaml":
        nested = candidate.parent / "compile" / "plan.yaml"
        if nested.exists():
            return nested
    return candidate


def resolve_normalized_path(path: str | Path) -> Path:
    candidate = Path(path)
    if candidate.exists():
        return candidate
    if candidate.name == "normalized.yaml":
        nested = candidate.parent / "compile" / "normalized.yaml"
        if nested.exists():
            return nested
    return candidate
