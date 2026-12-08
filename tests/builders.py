"""Shared test builders: a workflow with a few changes, and files on disk.

For YAML use ``hepflow.utils.write_yaml(data, path)``.

Start from the ``toy_workflow`` fixture (``tests/fixtures/workflows/toy_workflow.yaml`` plus the
toy registry) and state only what a test changes.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from copy import deepcopy
from pathlib import Path
from typing import Any

from hepflow.compiler.normalize import normalize_workflow
from hepflow.compiler.plan import build_plan_from_normalized
from hepflow.model.plan import ExecutionNode, ExecutionPlan


def modified(base: Mapping[str, Any], **changes: Any) -> dict[str, Any]:
    """A deep copy of ``base`` with ``changes`` applied; ``base`` is not touched.

    A dict value is merged into the existing dict, any other value replaces it, and
    ``None`` removes the key.
    """
    result = deepcopy(dict(base))
    _apply(result, changes)
    return result


def modified_stage(
    workflow: Mapping[str, Any], stage_id: str | None = None, **changes: Any
) -> dict[str, Any]:
    """A deep copy of ``workflow`` with ``changes`` applied to one analysis stage.

    The stage is the one with ``stage_id``, or the first stage. The rules are those of
    ``modified``: dicts merge (``params={"factor": 3}`` keeps the other params), other
    values replace, ``None`` removes the key.
    """
    result = deepcopy(dict(workflow))
    stages = result["analysis"]["stages"]
    if stage_id is None:
        stage = stages[0]
    else:
        stage = next((item for item in stages if item.get("id") == stage_id), None)
        if stage is None:
            raise KeyError(stage_id)
    _apply(stage, changes)
    return result


def _apply(target: dict[str, Any], changes: Mapping[str, Any]) -> None:
    for key, value in changes.items():
        if value is None:
            target.pop(key, None)
        elif isinstance(value, Mapping) and isinstance(target.get(key), dict):
            _apply(target[key], value)
        else:
            target[key] = deepcopy(value)


def toy_source(branches: Sequence[str] | None = ("pt",)) -> dict[str, Any]:
    """The ``toy.source`` entry of ``sources``; ``branches=None`` leaves the key out."""
    source: dict[str, Any] = {"kind": "toy.source", "stream_type": "event_stream"}
    if branches is not None:
        source["branches"] = list(branches)
    return source


def source_workflow(
    registry: Mapping[str, Any],
    datasets: Sequence[Mapping[str, Any]],
    *,
    branches: Sequence[str] | None = ("pt",),
    **changes: Any,
) -> dict[str, Any]:
    """A workflow with the toy source over ``datasets`` and no stages.

    Start from this when a test is about datasets and sources; ``changes`` follow the rules of
    ``modified`` (``execution={"file_access": [...]}``, ``analysis={"stages": [...]}``).
    """
    workflow: dict[str, Any] = {
        "version": "1.0",
        "registry": deepcopy(dict(registry)),
        "data": {"datasets": [deepcopy(dict(item)) for item in datasets]},
        "sources": {"events": toy_source(branches)},
    }
    return modified(workflow, **changes)


def plan_from(workflow: Mapping[str, Any], **kwargs: Any) -> ExecutionPlan:
    """The execution plan of ``workflow``: normalise, lower, plan.

    ``kwargs`` go to ``build_plan_from_normalized`` (``chunk_size=...``). Use the two calls
    themselves when the test needs the graph as well.
    """
    _graph, plan = build_plan_from_normalized(
        normalize_workflow(dict(workflow)), **kwargs
    )
    return plan


def stage_plan(
    registry: Mapping[str, Any],
    stages: list[dict[str, Any]],
    *,
    fields: Sequence[str],
    datasets: Sequence[Mapping[str, Any]] | None = None,
    sources: Mapping[str, Any] | None = None,
) -> ExecutionPlan:
    """The plan of ``stages`` over the toy source reading ``fields``.

    ``datasets`` default to one Monte Carlo sample; ``sources`` replaces the single toy source.
    """
    workflow = source_workflow(
        registry,
        datasets or [{"name": "sample", "files": ["sample.root"], "eventtype": "mc"}],
        branches=fields,
        analysis={"stages": stages},
    )
    if sources is not None:
        workflow["sources"] = deepcopy(dict(sources))
    return plan_from(workflow)


def execution_node(node_id: str, **fields: Any) -> ExecutionNode:
    """An ``ExecutionNode`` whose ``graph_node_id`` is its ``id``; ``fields`` are the other fields.

    Pass ``graph_node_id=...`` when a test needs them to differ.
    """
    fields.setdefault("graph_node_id", node_id)
    return ExecutionNode(id=node_id, **fields)


def write_file(path: Path, content: str | bytes = b"") -> Path:
    """``content`` at ``path``, creating its parent directories."""
    path.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(content, bytes):
        path.write_bytes(content)
    else:
        path.write_text(content, encoding="utf-8")
    return path


def write_files(root: Path, files: Mapping[str, str | bytes]) -> Path:
    """A tree of files below ``root``: ``{"pkg/__init__.py": "", ...}``."""
    for relative, content in files.items():
        write_file(root / relative, content)
    return root


def toy_product_registry() -> dict[str, Any]:
    return {
        "transforms": {
            "toy.product": {
                "spec": "tests.toy_components.products:TOY_PRODUCT_SPEC",
                "impl": "tests.toy_components.products:run_toy_product",
            },
            "toy.product_pair": {
                "spec": "tests.toy_components.products:TOY_PRODUCT_PAIR_SPEC",
                "impl": "tests.toy_components.products:run_toy_product_pair",
            },
        },
        "product_handlers": {
            "toy_product": {
                "merge": "tests.toy_components.products:merge_toy_products",
                "materialize": "tests.toy_components.products:materialize_toy_product",
            }
        },
    }


def stage_doc(
    stage_id: str,
    op: str,
    params: Mapping[str, Any] | None = None,
    *,
    from_: Any = None,
    **keys: Any,
) -> dict[str, Any]:
    """An ``analysis.stages`` entry: ``id``, ``op``, optional ``from`` and ``params``.

    Other keys (``needs``, ``role``, ``applies_to``, ``write``, ...) are passed as keywords.
    """
    doc: dict[str, Any] = {"id": stage_id, "op": op}
    if from_ is not None:
        doc["from"] = from_
    doc.update(keys)
    if params is not None:
        doc["params"] = dict(params)
    return doc


def scale_doc(stage_id: str, *, from_: Any = None, **params: Any) -> dict[str, Any]:
    """A ``toy.scale`` stage: ``scale_doc("A", source="pt", output="a_pt", from_="events")``."""
    return stage_doc(stage_id, "toy.scale", params, from_=from_)
