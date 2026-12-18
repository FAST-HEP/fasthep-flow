"""The fields a compiled workflow reads and writes, and the comparison of a producer with consumers.

Plan only: nothing is run and no file is opened, and nothing is inferred here. The sources come from
``plan.data_flow["required_sources"]`` and the writers from ``plan.data_flow["writers"]`` (see
``hepflow.compiler.writer_records``). Names with ``*`` or ``?`` cannot be resolved from the plan, and
names a writer generates itself are declared by its component spec, so both are reported as
``unknown`` and never as ``missing`` or ``unused``.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import PurePosixPath
from typing import Any, Literal

from hepflow.compiler.stream_flow import is_glob_pattern
from hepflow.model.plan import ExecutionPlan

FindingKind = Literal["missing", "unused", "passed_through", "derived", "unknown"]

_FILES_FAMILY = "artifacts/files/"


class UnmatchedHandoffError(ValueError):
    """A consumer source reads files that no writer of the producer claims."""


@dataclass(frozen=True, slots=True)
class SourceFields:
    source: str
    table: str | None
    files: tuple[str, ...]
    required: frozenset[str]
    wildcards: frozenset[str]
    logical_files: tuple[str, ...] = ()
    """The paths as the workflow wrote them, when ``files`` are URLs rewritten by ``file_access``."""


@dataclass(frozen=True, slots=True)
class WriterFields:
    node_id: str
    claim: str
    """The file path pattern the writer writes, for example ``artifacts/files/x/{dataset}/{part}.root``."""
    table: str | None
    produced: frozenset[str]
    unknown: frozenset[str]
    generated: tuple[str, ...] = ()
    """Templates of the names the writer generates itself, for example ``n{field}``."""


@dataclass(frozen=True, slots=True)
class StageFields:
    workflow: str
    sources: tuple[SourceFields, ...]
    writers: tuple[WriterFields, ...]


@dataclass(frozen=True, slots=True)
class Finding:
    kind: FindingKind
    field: str
    producer_output: str | None = None
    consumer: str | None = None
    source: str | None = None
    detail: str | None = None


@dataclass(frozen=True, slots=True)
class FieldSetReport:
    producer: StageFields
    consumers: tuple[StageFields, ...]
    findings: tuple[Finding, ...]


def describe_stage_fields(
    plan: ExecutionPlan, *, workflow: str, dataset: str | None = None
) -> StageFields:
    """Required fields per source and written fields per writer of ``plan``.

    Without ``dataset`` the sets are the union over the datasets of the plan; with it, those of that
    dataset (nodes can apply to some datasets only).
    """
    records = dict(plan.context.get("datasets") or {})
    if dataset is not None and dataset not in records:
        known = ", ".join(sorted(records)) or "none"
        raise ValueError(
            f"{workflow} has no dataset {dataset!r}; its datasets: {known}"
        )
    names = [dataset] if dataset is not None else list(records)
    flow = plan.data_flow
    files = _files(records, names, "files")
    logical = _files(records, names, "logical_files")
    sources = tuple(
        _source_fields(node, flow, names, files, logical)
        for node in plan.nodes
        if node.role == "source"
    )
    writers = tuple(
        _writer_fields(node_id, record, list(records), dataset)
        for node_id, record in sorted((flow.get("writers") or {}).items())
    )
    return StageFields(workflow, sources, writers)


def _files(records: dict[str, Any], names: list[str], key: str) -> tuple[str, ...]:
    return tuple(
        str(path) for name in names for path in (records.get(name) or {}).get(key) or []
    )


def _source_fields(
    node: Any,
    flow: dict[str, Any],
    names: list[str],
    files: tuple[str, ...],
    logical: tuple[str, ...],
) -> SourceFields:
    by_dataset = flow.get("required_sources_by_dataset") or {}
    sets = [by_dataset[name] for name in names if name in by_dataset]
    required: set[str] = set()
    for stream in sets or [flow.get("required_sources") or {}]:
        required.update((stream.get(node.source_name) or {}).get("branches") or [])
    table = node.params.get("tree")
    return SourceFields(
        source=node.source_name,
        table=str(table) if table else None,
        files=files,
        logical_files=logical,
        required=frozenset(n for n in required if not is_glob_pattern(n)),
        wildcards=frozenset(n for n in required if is_glob_pattern(n)),
    )


def _writer_fields(
    node_id: str, record: dict[str, Any], datasets: list[str], dataset: str | None
) -> WriterFields:
    common = record.get("fields") or []
    differing = record.get("fields_by_dataset") or {}
    chosen = [dataset] if dataset is not None else datasets
    fields: set[str] = set(common) if not chosen else set()
    for name in chosen:
        fields.update(differing.get(name, common))
    return WriterFields(
        node_id=node_id,
        claim=str(record["claim"]),
        table=record.get("table"),
        produced=frozenset(fields),
        unknown=frozenset(record.get("patterns") or []),
        generated=tuple(record.get("generated") or []),
    )


def compare_stage_fields(
    producer: StageFields, consumers: Sequence[StageFields]
) -> FieldSetReport:
    """Findings for ``producer`` against every source of ``consumers``."""
    findings: list[Finding] = []
    read_from_input = frozenset().union(*(s.required for s in producer.sources))
    matched: dict[str, list[tuple[StageFields, SourceFields]]] = {
        w.node_id: [] for w in producer.writers
    }
    for consumer in consumers:
        for source in consumer.sources:
            writer = _matching_writer(producer, source, consumer.workflow)
            matched[writer.node_id].append((consumer, source))
            findings.extend(_requirement_findings(writer, consumer, source))
    for writer in producer.writers:
        findings.extend(
            _writer_findings(writer, matched[writer.node_id], read_from_input)
        )
    return FieldSetReport(producer, tuple(consumers), tuple(findings))


def _matching_writer(
    producer: StageFields, source: SourceFields, consumer: str
) -> WriterFields:
    for writer in producer.writers:
        if _table_matches(writer.table, source.table) and any(
            _file_matches(writer.claim, name)
            for name in source.logical_files or source.files
        ):
            return writer
    written = ", ".join(f"{w.claim!r} (table {w.table!r})" for w in producer.writers)
    raise UnmatchedHandoffError(
        f"source {source.source!r} of {consumer} reads {_few(source.logical_files or source.files)} "
        f"(table {source.table!r}), "
        f"which no writer of {producer.workflow} writes; writers: {written or 'none'}"
    )


def _few(files: Sequence[str], limit: int = 2) -> str:
    shown = ", ".join(repr(name) for name in files[:limit])
    return f"{shown} and {len(files) - limit} more" if len(files) > limit else shown


def _table_matches(written: str | None, read: str | None) -> bool:
    return written is None or read is None or written == read


def _file_matches(claim: str, read_path: str) -> bool:
    """A read file is a file a writer writes, or a glob over such files.

    ``claim`` is the writer's path pattern from the plan: ``{dataset}`` and ``{part}`` each stand for
    one path component. A relative claim lies in the files family, so it is matched by reads that
    contain ``artifacts/files/`` or are relative to it, never by a bare absolute path.
    """
    read = read_path.removeprefix("./")
    if claim.startswith("/"):
        if not read.startswith("/"):
            return False
    elif _FILES_FAMILY in read:
        read = _FILES_FAMILY + read.split(_FILES_FAMILY, 1)[1]
    elif read.startswith("/"):
        return False
    else:
        read = _FILES_FAMILY + read
    written = ["*" if "{" in part else part for part in PurePosixPath(claim).parts]
    reads = PurePosixPath(read).parts
    if not is_glob_pattern(read):
        return len(reads) == len(written) and all(map(fnmatchcase, reads, written))
    literal: list[str] = []
    for part in reads:
        if is_glob_pattern(part):
            break
        literal.append(part)
    return all(fnmatchcase(r, w) for r, w in zip(literal, written, strict=False))


def _requirement_findings(
    writer: WriterFields, consumer: StageFields, source: SourceFields
) -> Iterable[Finding]:
    where = {
        "producer_output": writer.node_id,
        "consumer": consumer.workflow,
        "source": source.source,
    }
    for field in sorted(source.required - writer.produced):
        if any(fnmatchcase(field, pattern) for pattern in writer.unknown):
            yield Finding(
                "unknown",
                field,
                detail="a pattern in the writer may produce it",
                **where,
            )
        elif _is_generated(field, writer):
            yield Finding(
                "unknown", field, detail="the writer generates such names", **where
            )
        else:
            yield Finding("missing", field, **where)
    for pattern in sorted(source.wildcards):
        yield Finding("unknown", pattern, detail="consumer reads a pattern", **where)


def _is_generated(field: str, writer: WriterFields) -> bool:
    """The writer's spec declares a name like ``field`` that it generates from the written fields."""
    collections = {name.rsplit("_", 1)[0] for name in writer.produced if "_" in name}
    for template in writer.generated:
        if "{field}" in template and field in {
            template.replace("{field}", name) for name in writer.produced
        }:
            return True
        if "{collection}" in template and field in {
            template.replace("{collection}", name) for name in collections
        }:
            return True
    return False


def _writer_findings(
    writer: WriterFields,
    readers: list[tuple[StageFields, SourceFields]],
    read_from_input: frozenset[str],
) -> Iterable[Finding]:
    for field in sorted(writer.unknown):
        yield Finding("unknown", field, writer.node_id, detail="pattern in the writer")
    for field in sorted(writer.produced):
        used = any(
            field in source.required
            or any(fnmatchcase(field, pattern) for pattern in source.wildcards)
            for _consumer, source in readers
        )
        if not used:
            yield Finding("unused", field, writer.node_id)
        if field in read_from_input:
            yield Finding("passed_through", field, writer.node_id)
        else:
            yield Finding("derived", field, writer.node_id, detail="inputs unknown")
