from __future__ import annotations

import json
from typing import Any

from tests.boundary_helpers import Sentinel, add_node, toy_partition

from hepflow.api import compile_workflow_file, run_plan_file
from hepflow.model.io import OutputResult
from hepflow.model.plan import (
    ExecutionPlan,
)
from hepflow.registry.loaders import (
    resolve_runtime_registry,
)
from hepflow.runtime.boundary import (
    PartitionExecutionSummary,
    extract_boundary_products,
    plan_partition_boundary,
)
from hepflow.runtime.engine import execute_plan_locally
from hepflow.utils import write_yaml


def test_histogram_execution_policy_is_partition_scoped(
    toy_workflow: dict[str, Any],
    tmp_path,
) -> None:
    workflow = {
        **toy_workflow,
        "analysis": {
            "stages": [
                {
                    "id": "RecoilHist",
                    "op": "hep.hist",
                    "params": {"name": "recoil"},
                }
            ]
        },
    }
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)

    from hepflow.api import compile_workflow_file  # noqa: PLC0415

    plan = compile_workflow_file(workflow_path, outdir=tmp_path / "build", chunk_size=2)
    hist_node = plan.get_node("stage.RecoilHist")

    assert hist_node.outputs == {"hist": "histogram"}
    assert hist_node.input_scope == "partition"
    assert hist_node.output_scope == "partition"
    assert hist_node.partitioning.mode == "dataset_chunks"


def test_local_histogram_only_execution_prunes_event_streams_before_merge(
    toy_workflow: dict[str, Any],
    tmp_path,
) -> None:
    workflow = _histogram_workflow(
        toy_workflow,
        product_handlers={
            "event_stream": {
                "boundary": {"retain": False, "representation": "value"},
                "merge": "tests.toy_components.products:fail_toy_event_stream_merge",
            },
            "histogram": {
                "boundary": {"retain": True, "representation": "value"},
                "combine": "tests.toy_components.products:combine_toy_histograms",
                "merge": "tests.toy_components.products:merge_toy_histograms",
                "materialize": "tests.toy_components.products:materialize_toy_histogram",
            },
        },
    )
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"
    compile_workflow_file(workflow_path, outdir=build_dir, chunk_size=1)

    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    assert result.success is True
    outputs = result.outputs["value_store"]
    assert isinstance(outputs, list)
    assert all(isinstance(item, PartitionExecutionSummary) for item in outputs)
    assert [
        [(product.node_id, product.output_name) for product in item.products]
        for item in outputs
    ] == [
        [("stage.RecoilHist", "hist")],
        [("stage.RecoilHist", "hist")],
        [("stage.RecoilHist", "hist")],
        [("stage.RecoilHist", "hist")],
    ]
    histogram_path = build_dir / "artifacts" / "histograms" / "stage.RecoilHist.json"
    assert json.loads(histogram_path.read_text(encoding="utf-8")) == {"entries": 4}


def test_local_execution_retains_wider_scope_event_stream_and_invokes_merge(
    toy_workflow: dict[str, Any],
    tmp_path,
) -> None:
    workflow = {
        **_partitioned_workflow(toy_workflow),
        "registry": {
            **toy_workflow["registry"],
            "product_handlers": {
                "event_stream": {
                    "boundary": {"retain": False, "representation": "value"},
                    "merge": "tests.toy_components.products:merge_toy_event_streams",
                }
            },
        },
    }
    workflow["analysis"]["stages"][0]["write"] = [
        {"kind": "toy.write", "path": "dataset.json", "when": "dataset"},
    ]
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    build_dir = tmp_path / "build"
    compile_workflow_file(workflow_path, outdir=build_dir, chunk_size=1)

    result = run_plan_file(build_dir / "compile" / "plan.yaml", outdir=build_dir)

    assert result.success is True
    outputs = result.outputs["value_store"]
    assert isinstance(outputs, list)
    assert all(isinstance(item, PartitionExecutionSummary) for item in outputs)
    assert all(
        ("stage.Scale", "stream")
        in [(product.node_id, product.output_name) for product in item.products]
        for item in outputs
    )
    payload = json.loads(
        (build_dir / "artifacts" / "files" / "dataset.json").read_text(encoding="utf-8")
    )
    assert payload["scaled_pt"] == [24, 36, 42, 56]


def test_partition_writer_manifest_uses_boundary_artifact_references(
    tmp_path,
) -> None:
    plan = ExecutionPlan()
    add_node(
        plan,
        "write.skim",
        role="sink",
        outputs={"artifact": "artifact"},
    )
    registry = resolve_runtime_registry({})
    boundary = plan_partition_boundary(plan, runtime_registry=registry)
    partition = toy_partition()
    output = OutputResult(
        kind="root_tree",
        path="artifacts/files/skim/toy/0_0.root",
        metadata={
            "writer_manifest": {
                "kind": "root_tree",
                "name": "skim",
                "node_id": "write.skim",
                "input_node": "stage.Select",
                "tree": "Events",
                "path": "artifacts/files/skim/toy/0_0.root",
                "path_type": "relative_to_outdir",
                "dataset": "toy",
                "partition": 0,
                "attempt": 0,
                "entries": 1,
                "size_bytes": 12,
                "format": "root",
            }
        },
    )
    value_store = {
        ("write.skim", "artifact"): output,
        ("stage.Select", "stream"): Sentinel("stream"),
    }
    products = extract_boundary_products(
        plan,
        value_store,
        partition=partition,
        boundary=boundary,
        runtime_registry=registry,
    )
    compact_store = {product.key(): product.value for product in products}

    from hepflow.runtime.writer_manifests import write_writer_manifests  # noqa: PLC0415

    write_writer_manifests(
        plan,
        stores=[compact_store],
        partitions=[partition],
        outdir=tmp_path,
    )

    assert compact_store == {("write.skim", "artifact"): output}
    manifest = json.loads(
        (tmp_path / "artifacts" / "files" / "skim" / "manifest.json").read_text(
            encoding="utf-8"
        )
    )
    assert manifest["datasets"]["toy"]["files"][0]["path"] == (
        "artifacts/files/skim/toy/0_0.root"
    )


def test_execute_plan_locally_returns_partition_boundary_results(
    toy_workflow: dict[str, Any],
    tmp_path,
) -> None:
    workflow = _histogram_workflow(toy_workflow)
    workflow_path = tmp_path / "workflow.yaml"
    write_yaml(workflow, workflow_path)
    plan = compile_workflow_file(workflow_path, outdir=tmp_path / "build", chunk_size=2)

    results = execute_plan_locally(
        plan,
        ctx={"outdir": str(tmp_path / "build")},
        partitions=plan.partitions,
    )

    assert all(isinstance(item, PartitionExecutionSummary) for item in results)
    assert [
        [(product.node_id, product.output_name) for product in item.products]
        for item in results
        if isinstance(item, PartitionExecutionSummary)
    ] == [[("stage.RecoilHist", "hist")], [("stage.RecoilHist", "hist")]]


def _partitioned_workflow(toy_workflow: dict[str, Any]) -> dict[str, Any]:
    return {
        **toy_workflow,
        "data": {
            "datasets": [
                {
                    "name": "toydata",
                    "files": ["toy://events"],
                    "nevents": 4,
                }
            ]
        },
    }


def _histogram_workflow(
    toy_workflow: dict[str, Any],
    *,
    product_handlers: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        **_partitioned_workflow(toy_workflow),
        "registry": {
            **toy_workflow["registry"],
            "product_handlers": product_handlers
            or {
                "histogram": {
                    "boundary": {"retain": True, "representation": "value"},
                    "combine": "tests.toy_components.products:combine_toy_histograms",
                    "merge": "tests.toy_components.products:merge_toy_histograms",
                }
            },
        },
        "analysis": {
            "stages": [
                {
                    "id": "RecoilHist",
                    "op": "hep.hist",
                    "params": {"name": "recoil"},
                }
            ]
        },
    }
