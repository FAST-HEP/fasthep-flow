from __future__ import annotations

import json
from typing import Any, Literal

import pytest
from tests.boundary_helpers import add_node, toy_partition

from hepflow.model.io import ArtifactManifest, OutputResult
from hepflow.model.plan import (
    ExecutionPartition,
    ExecutionPlan,
)
from hepflow.model.products import (
    BoundaryProduct,
    ProductBoundaryPolicy,
    ProductHandlerEntry,
)
from hepflow.registry.runtime import RuntimeRegistry
from hepflow.runtime.artifacts import merge_artifact_products
from hepflow.runtime.boundary import (
    PartitionBoundaryResult,
    ProductAccumulator,
)


def test_product_accumulator_combines_histograms_incrementally() -> None:
    from tests.toy_components import products as toy_products  # noqa: PLC0415

    toy_products.TOY_COMBINE_CALLS.clear()
    plan = ExecutionPlan()
    add_node(plan, "stage.RecoilHist", outputs={"hist": "histogram"})
    registry = RuntimeRegistry(
        product_handlers={
            "histogram": ProductHandlerEntry(
                combine=toy_products.combine_toy_histograms,
                merge=toy_products.merge_toy_histograms,
                boundary=ProductBoundaryPolicy(retain=True, representation="value"),
            )
        }
    )
    accumulator = ProductAccumulator(
        plan, runtime_registry=registry, dataset_name="toy"
    )

    for index in range(100):
        partition = toy_partition(index=index)
        accumulator.add_result(
            PartitionBoundaryResult(
                partition=partition,
                products=[
                    _boundary_product(
                        node_id="stage.RecoilHist",
                        output_name="hist",
                        kind="histogram",
                        value={"entries": 1},
                        partition=partition,
                    )
                ],
            )
        )

    assert len(toy_products.TOY_COMBINE_CALLS) == 99
    assert accumulator.finalize() == {("stage.RecoilHist", "hist"): {"entries": 100}}


def test_product_accumulator_collects_event_streams_until_final_merge() -> None:
    from tests.toy_components import products as toy_products  # noqa: PLC0415

    toy_products.TOY_EVENT_STREAM_MERGE_CALLS.clear()
    plan = ExecutionPlan()
    add_node(plan, "stage.Scale", outputs={"stream": "event_stream"})
    registry = RuntimeRegistry(
        product_handlers={
            "event_stream": ProductHandlerEntry(
                merge=toy_products.merge_toy_event_streams,
                boundary=ProductBoundaryPolicy(retain=False, representation="value"),
            )
        }
    )
    accumulator = ProductAccumulator(
        plan, runtime_registry=registry, dataset_name="toy"
    )

    for index in range(4):
        partition = toy_partition(index=index)
        accumulator.add_result(
            PartitionBoundaryResult(
                partition=partition,
                products=[
                    _boundary_product(
                        node_id="stage.Scale",
                        output_name="stream",
                        kind="event_stream",
                        value={"pt": [index]},
                        partition=partition,
                    )
                ],
            )
        )

    assert toy_products.TOY_EVENT_STREAM_MERGE_CALLS == []
    assert accumulator.finalize() == {("stage.Scale", "stream"): {"pt": [0, 1, 2, 3]}}
    assert len(toy_products.TOY_EVENT_STREAM_MERGE_CALLS) == 1
    assert len(toy_products.TOY_EVENT_STREAM_MERGE_CALLS[0]) == 4


def _skim_output(index: int) -> OutputResult:
    """The root_tree writer output of partition ``index`` of dataset ``toy``."""
    path = f"artifacts/files/skim/toy/0_{index}.root"
    return OutputResult(
        kind="root_tree",
        path=path,
        metadata={
            "writer_manifest": {
                "kind": "root_tree",
                "name": "skim",
                "node_id": "write.skim",
                "input_node": "stage.Select",
                "tree": "Events",
                "path": path,
                "path_type": "relative_to_outdir",
                "dataset": "toy",
                "partition": index,
                "attempt": 0,
                "entries": index + 1,
                "size_bytes": 12,
                "format": "root",
            }
        },
    )


def test_product_accumulator_merges_artifacts_and_writer_manifests_list_them(
    tmp_path,
) -> None:
    from tests.toy_components import products as toy_products  # noqa: PLC0415

    from hepflow.runtime.writer_manifests import write_writer_manifests  # noqa: PLC0415

    plan = ExecutionPlan()
    add_node(plan, "stage.RecoilHist", outputs={"hist": "histogram"})
    add_node(plan, "write.skim", role="sink", outputs={"artifact": "artifact"})
    registry = RuntimeRegistry(
        product_handlers={
            "artifact": ProductHandlerEntry(
                merge=merge_artifact_products,
                boundary=ProductBoundaryPolicy(retain=True, representation="reference"),
            ),
            "histogram": ProductHandlerEntry(
                combine=toy_products.combine_toy_histograms,
                merge=toy_products.merge_toy_histograms,
                boundary=ProductBoundaryPolicy(retain=True, representation="value"),
            ),
        }
    )
    accumulator = ProductAccumulator(
        plan, runtime_registry=registry, dataset_name="toy"
    )

    outputs = [_skim_output(index) for index in range(2)]
    for index, output in enumerate(outputs):
        partition = toy_partition(index=index)
        accumulator.add_result(
            PartitionBoundaryResult(
                partition=partition,
                products=[
                    _boundary_product(
                        node_id="stage.RecoilHist",
                        output_name="hist",
                        kind="histogram",
                        value={"entries": 1},
                        partition=partition,
                    ),
                    _boundary_product(
                        node_id="write.skim",
                        output_name="artifact",
                        kind="artifact",
                        value=output,
                        partition=partition,
                        representation="reference",
                    ),
                ],
            )
        )

    finalized = accumulator.finalize()
    assert finalized[("stage.RecoilHist", "hist")] == {"entries": 2}
    manifest = finalized[("write.skim", "artifact")]
    assert isinstance(manifest, ArtifactManifest)
    assert [part.uri for part in manifest.parts] == [output.path for output in outputs]

    write_writer_manifests(
        plan,
        stores=[{("write.skim", "artifact"): output} for output in outputs],
        partitions=[toy_partition(index=index) for index in range(2)],
        outdir=tmp_path,
    )
    manifest = json.loads(
        (tmp_path / "artifacts" / "files" / "skim" / "manifest.json").read_text(
            encoding="utf-8"
        )
    )
    assert [item["path"] for item in manifest["datasets"]["toy"]["files"]] == [
        "artifacts/files/skim/toy/0_0.root",
        "artifacts/files/skim/toy/0_1.root",
    ]


def test_product_accumulator_add_result_is_atomic_when_combine_fails() -> None:
    from tests.toy_components import products as toy_products  # noqa: PLC0415

    def failing_combine(left: Any, right: Any, **kwargs: Any) -> Any:
        del left, right, kwargs
        raise RuntimeError("planned combine failure")

    plan = ExecutionPlan()
    add_node(plan, "stage.FirstHist", outputs={"hist": "histogram"})
    add_node(plan, "stage.BadHist", outputs={"hist": "bad_histogram"})
    registry = RuntimeRegistry(
        product_handlers={
            "histogram": ProductHandlerEntry(
                combine=toy_products.combine_toy_histograms,
                merge=toy_products.merge_toy_histograms,
                boundary=ProductBoundaryPolicy(retain=True, representation="value"),
            ),
            "bad_histogram": ProductHandlerEntry(
                combine=failing_combine,
                boundary=ProductBoundaryPolicy(retain=True, representation="value"),
            ),
        }
    )
    accumulator = ProductAccumulator(
        plan, runtime_registry=registry, dataset_name="toy"
    )
    first_partition = toy_partition(index=0)
    second_partition = toy_partition(index=1)

    accumulator.add_result(
        PartitionBoundaryResult(
            partition=first_partition,
            products=[
                _boundary_product(
                    node_id="stage.FirstHist",
                    output_name="hist",
                    kind="histogram",
                    value={"entries": 1},
                    partition=first_partition,
                ),
                _boundary_product(
                    node_id="stage.BadHist",
                    output_name="hist",
                    kind="bad_histogram",
                    value={"entries": 1},
                    partition=first_partition,
                ),
            ],
        )
    )

    with pytest.raises(RuntimeError, match="planned combine failure"):
        accumulator.add_result(
            PartitionBoundaryResult(
                partition=second_partition,
                products=[
                    _boundary_product(
                        node_id="stage.FirstHist",
                        output_name="hist",
                        kind="histogram",
                        value={"entries": 10},
                        partition=second_partition,
                    ),
                    _boundary_product(
                        node_id="stage.BadHist",
                        output_name="hist",
                        kind="bad_histogram",
                        value={"entries": 10},
                        partition=second_partition,
                    ),
                ],
            )
        )

    assert accumulator.finalize() == {
        ("stage.FirstHist", "hist"): {"entries": 1},
        ("stage.BadHist", "hist"): {"entries": 1},
    }


def _boundary_product(
    *,
    node_id: str,
    output_name: str,
    kind: str,
    value: Any,
    partition: ExecutionPartition,
    representation: Literal["value", "reference", "materialize"] = "value",
) -> BoundaryProduct:
    return BoundaryProduct(
        node_id=node_id,
        output_name=output_name,
        kind=kind,
        dataset=partition.dataset,
        partition_id=partition.id,
        representation=representation,
        value=value,
    )


def _tagging_handler() -> ProductHandlerEntry:
    def combine(
        left: dict[str, Any],
        right: dict[str, Any],
        *,
        node: Any,
        output_name: str,
        dataset_name: str | None = None,
    ) -> dict[str, Any]:
        del node, output_name
        return {"n": left["n"] + right["n"], "dataset": dataset_name}

    def merge(
        values: list[dict[str, Any]],
        *,
        node: Any,
        output_name: str,
        dataset_name: str | None = None,
    ) -> dict[str, Any]:
        del node, output_name
        return {"n": sum(v["n"] for v in values), "dataset": dataset_name}

    return ProductHandlerEntry(
        combine=combine,
        merge=merge,
        boundary=ProductBoundaryPolicy(retain=True, representation="value"),
    )


@pytest.mark.parametrize("partitions", [1, 2])
def test_dataset_accumulator_tags_the_product_whatever_the_partition_count(
    partitions: int,
) -> None:
    # A dataset that ran one partition used to keep its raw value, without the dataset
    # identity every combined value carries, and the global fold then lost datasets.
    key = ("stage.Cut", "cutflow")
    plan = ExecutionPlan()
    add_node(plan, key[0], outputs={key[1]: "cutflow"})
    registry = RuntimeRegistry(product_handlers={"cutflow": _tagging_handler()})
    accumulator = ProductAccumulator(plan, runtime_registry=registry, dataset_name="dy")

    for _ in range(partitions):
        accumulator.add_value_store({key: {"n": 1}})

    assert accumulator.finalize()[key] == {"n": partitions, "dataset": "dy"}
