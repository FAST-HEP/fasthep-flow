from __future__ import annotations

import gc
import weakref
from typing import Any

import pytest
from tests.boundary_helpers import (
    Sentinel,
    add_node,
    boundary_registry,
    histogram_plan,
    toy_partition,
)

from hepflow.model.io import OutputResult
from hepflow.model.plan import (
    ExecutionNode,
    ExecutionPlan,
)
from hepflow.model.products import (
    ProductBoundaryPolicy,
    ProductHandlerEntry,
)
from hepflow.registry.loaders import (
    resolve_runtime_registry,
)
from hepflow.registry.runtime import RuntimeRegistry
from hepflow.runtime.boundary import (
    extract_boundary_products,
    plan_partition_boundary,
)


def test_artifact_reference_boundary_product_wraps_output_result_identity() -> None:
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
    output = OutputResult(kind="root_tree", path="artifacts/files/part001.root")
    value_store: dict[tuple[str, str], Any] = {
        ("write.skim", "artifact"): output,
        ("stage.Select", "stream"): {"pt": [1]},
    }

    products = extract_boundary_products(
        plan,
        value_store,
        partition=partition,
        boundary=boundary,
        runtime_registry=registry,
    )

    assert len(products) == 1
    product = products[0]
    assert product.node_id == "write.skim"
    assert product.output_name == "artifact"
    assert product.kind == "artifact"
    assert product.dataset == "toy"
    assert product.partition_id == "events__toy__0"
    assert product.representation == "reference"
    assert product.value is output
    assert value_store[("write.skim", "artifact")] is output


def test_extract_boundary_products_wraps_only_selected_values() -> None:
    plan = histogram_plan()
    registry = boundary_registry()
    boundary = plan_partition_boundary(plan, runtime_registry=registry)
    value_store = {
        ("stage.MainSelection", "stream"): {"pt": [1]},
        ("stage.RecoilHist", "hist"): "recoil",
        ("stage.HTHist", "hist"): "ht",
    }

    products = extract_boundary_products(
        plan,
        value_store,
        partition=toy_partition(),
        boundary=boundary,
        runtime_registry=registry,
    )

    assert [(product.node_id, product.value) for product in products] == [
        ("stage.RecoilHist", "recoil"),
        ("stage.HTHist", "ht"),
    ]
    assert ("stage.MainSelection", "stream") in value_store


def test_boundary_extraction_keeps_only_boundary_values() -> None:
    plan = histogram_plan()
    registry = boundary_registry()
    boundary = plan_partition_boundary(plan, runtime_registry=registry)
    value_store = {
        ("read.events", "stream"): {"pt": [1]},
        ("stage.ProjectEvents", "stream"): {"pt": [1]},
        ("stage.MainSelection", "stream"): {"pt": [1]},
        ("stage.RecoilHist", "hist"): "recoil",
        ("stage.HTHist", "hist"): "ht",
    }

    products = extract_boundary_products(
        plan,
        value_store,
        partition=toy_partition(),
        boundary=boundary,
        runtime_registry=registry,
    )
    compact_store = {product.key(): product.value for product in products}

    assert compact_store == {
        ("stage.RecoilHist", "hist"): "recoil",
        ("stage.HTHist", "hist"): "ht",
    }


def test_transient_partition_values_are_collectible_after_boundary_extraction() -> None:
    plan = histogram_plan()
    registry = boundary_registry()
    boundary = plan_partition_boundary(plan, runtime_registry=registry)
    transient = Sentinel("stream")
    retained = Sentinel("hist")
    transient_ref = weakref.ref(transient)
    retained_ref = weakref.ref(retained)
    value_store = {
        ("stage.MainSelection", "stream"): transient,
        ("stage.RecoilHist", "hist"): retained,
    }

    products = extract_boundary_products(
        plan,
        value_store,
        partition=toy_partition(),
        boundary=boundary,
        runtime_registry=registry,
    )
    del value_store
    del transient
    gc.collect()

    assert transient_ref() is None
    assert retained_ref() is retained
    assert products[0].value is retained


def test_extract_boundary_products_rejects_unimplemented_materialize_mode() -> None:
    plan = ExecutionPlan()
    add_node(plan, "stage.Large", outputs={"large": "large_product"})
    registry = RuntimeRegistry(
        product_handlers={
            "large_product": ProductHandlerEntry(
                boundary=ProductBoundaryPolicy(
                    retain=True,
                    representation="materialize",
                )
            )
        }
    )
    boundary = plan_partition_boundary(plan, runtime_registry=registry)

    with pytest.raises(NotImplementedError, match="Boundary materialization"):
        extract_boundary_products(
            plan,
            {("stage.Large", "large"): object()},
            partition=toy_partition(),
            boundary=boundary,
            runtime_registry=registry,
        )


def test_reference_boundary_rejects_plain_in_memory_values() -> None:
    plan = ExecutionPlan()
    add_node(plan, "write.skim", role="sink", outputs={"artifact": "artifact"})
    registry = RuntimeRegistry(
        product_handlers={
            "artifact": ProductHandlerEntry(
                boundary=ProductBoundaryPolicy(retain=True, representation="reference")
            )
        }
    )
    boundary = plan_partition_boundary(plan, runtime_registry=registry)

    with pytest.raises(ValueError, match="expected an ArtifactReference"):
        extract_boundary_products(
            plan,
            {("write.skim", "artifact"): {"path": "plain-dict.root"}},
            partition=toy_partition(),
            boundary=boundary,
            runtime_registry=registry,
        )


def test_value_boundary_carries_plain_values_without_materialization() -> None:
    plan = ExecutionPlan()
    add_node(plan, "stage.Payload", outputs={"payload": "toy_product"})
    registry = RuntimeRegistry(
        product_handlers={
            "toy_product": ProductHandlerEntry(
                boundary=ProductBoundaryPolicy(retain=True, representation="value")
            )
        }
    )
    boundary = plan_partition_boundary(plan, runtime_registry=registry)
    value = {"large": "but explicit value"}

    [product] = extract_boundary_products(
        plan,
        {("stage.Payload", "payload"): value},
        partition=toy_partition(),
        boundary=boundary,
        runtime_registry=registry,
    )

    assert product.value is value


def test_materialize_boundary_invokes_materializer_once_and_validates_result() -> None:
    calls: list[object] = []

    def materialize(
        value: object,
        *,
        node: ExecutionNode,
        output_name: str,
        dataset_name: str | None,
        partition: dict[str, Any],
        ctx: dict[str, Any],
        **kwargs: Any,
    ) -> OutputResult:
        del output_name, kwargs
        calls.append(value)
        return OutputResult(
            kind="artifact",
            path="memory://materialized",
            producer_node=node.id,
            output_name="artifact",
            dataset_name=dataset_name,
            partition_id=str(partition["id"]),
            partition_index=0,
            metadata={"ctx_outdir": ctx["outdir"]},
        )

    plan = ExecutionPlan()
    add_node(plan, "stage.Payload", outputs={"artifact": "artifact"})
    registry = RuntimeRegistry(
        product_handlers={
            "artifact": ProductHandlerEntry(
                materialize=materialize,
                boundary=ProductBoundaryPolicy(
                    retain=True, representation="materialize"
                ),
            )
        }
    )
    boundary = plan_partition_boundary(plan, runtime_registry=registry)

    [product] = extract_boundary_products(
        plan,
        {("stage.Payload", "artifact"): object()},
        partition=toy_partition(),
        boundary=boundary,
        runtime_registry=registry,
        ctx={"outdir": "build/test"},
    )

    assert len(calls) == 1
    assert isinstance(product.value, OutputResult)
    assert product.value.uri == "memory://materialized"
    assert product.value.metadata["ctx_outdir"] == "build/test"


def test_materialize_boundary_rejects_non_reference_result() -> None:
    plan = ExecutionPlan()
    add_node(plan, "stage.Payload", outputs={"artifact": "artifact"})
    registry = RuntimeRegistry(
        product_handlers={
            "artifact": ProductHandlerEntry(
                materialize=lambda value, **kwargs: {"path": "plain-dict.root"},
                boundary=ProductBoundaryPolicy(
                    retain=True, representation="materialize"
                ),
            )
        }
    )
    boundary = plan_partition_boundary(plan, runtime_registry=registry)

    with pytest.raises(ValueError, match="expected an ArtifactReference"):
        extract_boundary_products(
            plan,
            {("stage.Payload", "artifact"): object()},
            partition=toy_partition(),
            boundary=boundary,
            runtime_registry=registry,
            ctx={"outdir": "build/test"},
        )
