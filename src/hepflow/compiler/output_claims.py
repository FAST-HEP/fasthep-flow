from __future__ import annotations

import posixpath
import string
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from hepflow.build_layout import BuildPaths
from hepflow.model.plan import ExecutionNode, ExecutionPlan


@dataclass(frozen=True, slots=True)
class OutputClaim:
    key: tuple[str, str]
    display: str
    node_id: str
    declaration: str


def validate_output_claims(plan: ExecutionPlan) -> None:
    """Reject duplicate compiler-known static artifact outputs."""
    claims: dict[tuple[str, str], OutputClaim] = {}
    for reserved in _reserved_run_artifact_claims():
        claims[reserved.key] = reserved

    for node in plan.nodes:
        for claim in _node_output_claims(node):
            existing = claims.get(claim.key)
            if existing is not None:
                _raise_claim_collision(existing, claim)
            claims[claim.key] = claim


def partition_writer_roots(plan: ExecutionPlan) -> list[str]:
    """
    Top-level entries below the ``files`` root that partition writers create.

    Writers that run at ``partition_end`` write
    ``<root>/<path>`` with ``{dataset}`` and ``{part}`` filled in. A backend that
    delivers the files itself needs the names of what to deliver before the run:
    the first path component, with ``{dataset}`` expanded over the plan's
    datasets. Absolute paths are outside the root and are skipped. A first
    component that depends on the partition (``{part}``, ``{partition_id}``)
    cannot be listed in advance and raises ``ValueError``.
    """

    datasets = list(dict.fromkeys(partition.dataset for partition in plan.partitions))
    files_root = BuildPaths(root=Path()).artifact_dir("files")
    roots: list[str] = []
    for node in plan.nodes:
        if node.role != "sink":
            continue
        raw_path = dict(node.params or {}).get("path")
        if not isinstance(raw_path, str) or not raw_path.strip():
            continue
        when = node.sink_when
        if when != "partition_end":
            continue
        claim = _writer_claim_path(raw_path, when=when, node=node)
        if claim is None or claim.is_absolute():
            continue
        first = claim.relative_to(files_root).parts[0]
        tokens = _format_tokens(first)
        if tokens - {"dataset"}:
            raise ValueError(
                f"Cannot list the output of writer {node.id!r} in advance: the "
                f"first path component {first!r} depends on the partition. Start "
                "the path with a directory name or {dataset}."
            )
        names = (
            [first.replace("{dataset}", name) for name in datasets]
            if tokens
            else [first]
        )
        roots.extend(name for name in names if name not in roots)
    return roots


def writer_claim(node: ExecutionNode) -> str | None:
    """
    The file path pattern a writer sink claims, with ``{dataset}`` and ``{part}`` left in.

    The same path the run writes (``BuildPaths.writer_output_path``), for example
    ``artifacts/files/skims/x/{dataset}/{part}.root`` for ``skims/x.root`` at
    ``partition_end``. ``None`` when the node is not a writer or its path has tokens the
    compiler cannot claim.
    """
    raw_path = dict(node.params or {}).get("path")
    if node.role != "sink" or not isinstance(raw_path, str) or not raw_path.strip():
        return None
    claim = _writer_claim_path(raw_path, when=node.sink_when, node=node)
    return None if claim is None else claim.as_posix()


def _node_output_claims(node: ExecutionNode) -> list[OutputClaim]:
    if node.role != "sink":
        return []

    params = dict(node.params or {})
    if "path" in params:
        return _writer_path_claims(node, params)
    if "out" in params or isinstance(params.get("spec"), dict):
        return _render_output_claims(node, params)
    return []


def _writer_path_claims(
    node: ExecutionNode,
    params: dict[str, Any],
) -> list[OutputClaim]:
    raw_path = params.get("path")
    if not isinstance(raw_path, str) or not raw_path.strip():
        return []

    when = node.sink_when
    resolved_path = _writer_claim_path(raw_path, when=when, node=node)
    if resolved_path is None:
        return []

    claims = [
        OutputClaim(
            key=_path_key(resolved_path),
            display=_path_display(resolved_path),
            node_id=node.id,
            declaration=f"path: {raw_path}",
        )
    ]
    if when == "partition_end":
        manifest_path = (
            BuildPaths(root=Path()).artifact(
                "files",
                Path(raw_path).stem or "artifact",
            )
            / "manifest.json"
        )
        claims.append(
            OutputClaim(
                key=_path_key(manifest_path),
                display=_path_display(manifest_path),
                node_id=node.id,
                declaration=f"writer manifest from path: {raw_path}",
            )
        )
    return claims


def _render_output_claims(
    node: ExecutionNode,
    params: dict[str, Any],
) -> list[OutputClaim]:
    spec = dict(params.get("spec") or {})
    raw_out = params.get("out") or spec.get("out")
    if raw_out is None:
        raw_out = (
            node.meta.get("stage_id")
            or node.meta.get("node_id")
            or node.id
            or "artifact"
        )
        declaration = "<default out>"
    elif isinstance(raw_out, str) and raw_out.strip():
        declaration = f"out: {raw_out}"
    else:
        return []

    out_path = BuildPaths(root=Path()).render_output_path(
        str(raw_out), op=spec.get("op")
    )
    return [
        OutputClaim(
            key=_path_key(out_path),
            display=_path_display(out_path),
            node_id=node.id,
            declaration=declaration,
        )
    ]


def _reserved_run_artifact_claims() -> list[OutputClaim]:
    paths = BuildPaths(root=Path())
    reserved_paths = [
        paths.compile_file("normalized.yaml"),
        paths.compile_file("plan.yaml"),
        paths.compile_file("analysis.ir.yaml"),
        paths.compile_file("deps.yaml"),
        paths.compile_file("report.compile.yaml"),
        paths.compile_file("worker_environment.json"),
        paths.render_dir() / "report.render.json",
        paths.artifact_dir("histograms") / "manifest.json",
        paths.artifact_dir("cutflows") / "manifest.json",
        paths.provenance_manifest(),
        paths.provenance_execution(),
        paths.run_summary(),
    ]
    return [
        OutputClaim(
            key=_path_key(path),
            display=_path_display(path),
            node_id="<reserved run artifact>",
            declaration="reserved run artifact",
        )
        for path in reserved_paths
    ]


_CLAIM_TOKENS = ("dataset", "part", "partition_id", "node_id")


def _writer_claim_path(
    raw_path: str,
    *,
    when: str,
    node: ExecutionNode,
) -> Path | None:
    """The path a writer claims; the partition tokens stay as ``{dataset}`` and so on."""
    unknown = _format_tokens(raw_path) - set(_CLAIM_TOKENS)
    if unknown:
        return None
    values = {token: "{" + token + "}" for token in _CLAIM_TOKENS}
    values["node_id"] = node.id
    return BuildPaths(root=Path()).writer_output_path(
        raw_path, when=when, values=values
    )


def _format_tokens(value: str) -> set[str]:
    """The ``{token}`` names in ``value``; a malformed template reports ``{"?"}``."""
    try:
        return {
            field
            for _text, field, _spec, _conversion in string.Formatter().parse(value)
            if field
        }
    except ValueError:
        return {"?"}


def _path_key(path: Path) -> tuple[str, str]:
    if path.is_absolute():
        return ("absolute", path.resolve(strict=False).as_posix())
    normalized = posixpath.normpath(PurePosixPath(path).as_posix())
    return ("relative", normalized)


def _path_display(path: Path) -> str:
    key = _path_key(path)
    return key[1]


def _raise_claim_collision(existing: OutputClaim, claim: OutputClaim) -> None:
    raise ValueError(
        "Conflicting output artifact claim for "
        f"{claim.display!r}: node {existing.node_id!r} declares "
        f"{existing.declaration!r}, and node {claim.node_id!r} declares "
        f"{claim.declaration!r}. Output paths and artifact identities must be unique; "
        "last-write-wins output overwrites are not allowed."
    )
