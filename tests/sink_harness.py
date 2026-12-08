"""Run a sink implementation the way the engine does: context, artifact root, stored outputs."""

from __future__ import annotations

from pathlib import Path
from typing import Any, NamedTuple

from hepflow.runtime.handlers import run_sink_impl
from hepflow.runtime.node_outputs import store_node_outputs


class SinkRun(NamedTuple):
    """What ``run_sink`` produced: the sink's result, its artifact root and the context it saw."""

    result: Any
    root: Any
    ctx: dict[str, Any]


def run_sink(
    tmp_path: Path,
    impl: Any,
    *,
    params: dict[str, Any],
    node_id: str,
    sink_name: str = "toy",
    partition_id: str = "p0",
    **extra_ctx: Any,
) -> SinkRun:
    """Call ``impl`` as a sink of ``node_id`` for the partition ``partition_id`` of dataset ``ds``.

    ``extra_ctx`` entries (``artifact_root``, ``output_destination``) join the context.
    """
    ctx = {
        "outdir": str(tmp_path / "build"),
        "dataset_name": "ds",
        "partition": {"id": partition_id, "dataset": "ds", "part": "0_0"},
        **extra_ctx,
    }
    result, root = run_sink_impl(
        sink_name=sink_name,
        impl=impl,
        target={"x": 1},
        params=params,
        ctx=ctx,
        meta={"node_id": node_id},
    )
    return SinkRun(result, root, ctx)


def stored_artifact(run: SinkRun, node_id: str, *, sink_name: str = "toy") -> Any:
    """The ``artifact`` output of ``node_id`` as ``store_node_outputs`` stores ``run``."""
    store: dict[tuple[str, str], Any] = {}
    store_node_outputs(
        node_id,
        {"artifact": "artifact"},
        run.result,
        store,
        ctx=run.ctx,
        artifact_root=run.root,
        sink=sink_name,
    )
    return store[(node_id, "artifact")]
