"""The compiler's output claims must predict the paths the runtime resolves.

The collision check in ``compiler/output_claims.py`` is only correct while it and
``runtime/handlers.py`` apply the same path rules.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from hepflow.compiler.output_claims import _render_output_claims, _writer_claim_path
from hepflow.model.plan import ExecutionNode
from hepflow.runtime.handlers import (
    _derive_artifact_output_path,
    _resolve_writer_paths_for_context,
)

PARTITION = {"id": "events__ds__0", "dataset": "ds", "part": "0_0"}
NODE_ID = "write.W.0"


def _sink_node(**params: object) -> ExecutionNode:
    return ExecutionNode(
        id=NODE_ID,
        graph_node_id=NODE_ID,
        role="sink",
        impl="toy.sink",
        params=dict(params),
    )


@pytest.mark.parametrize("when", ["partition_end", "run_end"])
@pytest.mark.parametrize(
    "template",
    [
        "skims/x.root",
        "x/{dataset}/{part}.root",
        "{node_id}.root",
        "a/{partition_id}.root",
        "plain.root",
    ],
)
def test_writer_claim_matches_resolved_runtime_path(
    template: str, when: str, tmp_path: Path
) -> None:
    claim = _writer_claim_path(template, when=when, node=_sink_node(path=template))
    assert claim is not None
    expected = (
        claim.as_posix()
        .replace("{dataset}", "ds")
        .replace("{part}", "0_0")
        .replace("{partition_id}", PARTITION["id"])
    )

    resolved = _resolve_writer_paths_for_context(
        {"path": template},
        when=when,
        ctx={
            "outdir": str(tmp_path),
            "partition": PARTITION,
            "dataset_name": "ds",
        },
        meta={"node_id": NODE_ID},
    )

    assert Path(resolved["path"]).relative_to(tmp_path).as_posix() == expected


def test_absolute_writer_path_is_kept_by_both(tmp_path: Path) -> None:
    template = str(tmp_path / "out" / "x.root")

    claim = _writer_claim_path(template, when="run_end", node=_sink_node(path=template))
    resolved = _resolve_writer_paths_for_context(
        {"path": template},
        when="run_end",
        ctx={"outdir": str(tmp_path / "build")},
        meta={"node_id": NODE_ID},
    )

    assert claim == Path(template)
    assert resolved["path"] == template


@pytest.mark.parametrize(
    "params",
    [
        {"out": "cutflow"},
        {"out": "plots/h.pdf"},
        {"spec": {"op": "hep.render.cutflow_csv", "out": "cf"}},
        {"spec": {"op": "hep.render.hist", "out": "h"}},
        {"out": "/abs/h.png"},
    ],
)
def test_render_claim_matches_derived_runtime_path(
    params: dict[str, object], tmp_path: Path
) -> None:
    (claim,) = _render_output_claims(_sink_node(**params), dict(params))
    derived = _derive_artifact_output_path(
        dict(params), ctx={"outdir": str(tmp_path)}, meta={"node_id": NODE_ID}
    )

    if Path(claim.display).is_absolute():
        assert derived == claim.display
    else:
        assert Path(derived).relative_to(tmp_path).as_posix() == claim.display


@pytest.mark.parametrize("template", ["x{.root", "x}.root", "{unknown}/x.root"])
def test_template_the_compiler_cannot_claim_is_skipped(template: str) -> None:
    assert (
        _writer_claim_path(template, when="run_end", node=_sink_node(path=template))
        is None
    )
