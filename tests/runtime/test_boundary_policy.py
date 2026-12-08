from __future__ import annotations

import pytest
from tests.boundary_helpers import add_node, boundary_registry, histogram_plan

from hepflow.model.plan import (
    ExecutionPlan,
)
from hepflow.model.products import (
    ProductBoundaryPolicy,
)
from hepflow.registry.loaders import (
    resolve_runtime_registry,
    runtime_registry_from_config,
)
from hepflow.runtime.boundary import (
    plan_partition_boundary,
)


def test_product_handler_boundary_policy_defaults_are_backward_compatible() -> None:
    registry = runtime_registry_from_config(
        {"product_handlers": {"event_stream": {"merge": "builtins:list"}}}
    )

    assert registry.product_handlers["event_stream"].boundary == ProductBoundaryPolicy()
    assert registry.product_handlers["event_stream"].combine is None


def test_product_handler_combine_loads_when_present() -> None:
    registry = runtime_registry_from_config(
        {
            "product_handlers": {
                "histogram": {
                    "combine": "tests.toy_components.products:combine_toy_histograms"
                }
            }
        }
    )

    assert callable(registry.product_handlers["histogram"].combine)


def test_product_handler_combine_rejects_non_callable() -> None:
    with pytest.raises(TypeError, match="Product handler combine 'histogram'"):
        runtime_registry_from_config(
            {"product_handlers": {"histogram": {"combine": "math:pi"}}}
        )


@pytest.mark.parametrize(
    ("representation", "retain"),
    [
        ("value", True),
        ("reference", True),
        ("materialize", False),
        ("persist", True),
    ],
)
def test_product_handler_boundary_policy_loads_explicit_modes(
    representation: str,
    retain: bool,
) -> None:
    registry = runtime_registry_from_config(
        {
            "product_handlers": {
                "thing": {
                    "boundary": {
                        "retain": retain,
                        "representation": representation,
                    }
                }
            }
        }
    )

    policy = registry.product_handlers["thing"].boundary
    assert policy.retain is retain
    assert policy.representation == representation


def test_product_handler_boundary_policy_rejects_invalid_representation() -> None:
    with pytest.raises(ValueError, match="representation must be one of"):
        runtime_registry_from_config(
            {
                "product_handlers": {
                    "thing": {
                        "boundary": {
                            "retain": True,
                            "representation": "large-memory-object",
                        }
                    }
                }
            }
        )


def test_product_handler_boundary_policy_rejects_invalid_retain_type() -> None:
    with pytest.raises(TypeError, match="retain must be boolean"):
        runtime_registry_from_config(
            {
                "product_handlers": {
                    "thing": {
                        "boundary": {
                            "retain": "yes",
                            "representation": "value",
                        }
                    }
                }
            }
        )


def test_generic_artifact_policy_is_available_from_resolved_registry() -> None:
    registry = resolve_runtime_registry({})

    assert registry.product_handlers["artifact"].boundary == ProductBoundaryPolicy(
        retain=True,
        representation="reference",
    )


def test_histogram_boundary_plan_retains_histograms_not_intermediate_streams() -> None:
    plan = histogram_plan()
    registry = boundary_registry()

    boundary = plan_partition_boundary(plan, runtime_registry=registry)

    assert [(spec.node_id, spec.output_name, spec.kind) for spec in boundary] == [
        ("stage.RecoilHist", "hist", "histogram"),
        ("stage.HTHist", "hist", "histogram"),
        ("stage.MHTHist", "hist", "histogram"),
        ("stage.nJetHist", "hist", "histogram"),
        ("stage.nBJetHist", "hist", "histogram"),
    ]
    assert all("retained_product" in spec.reasons for spec in boundary)


def test_wider_scope_consumer_retains_transient_event_stream() -> None:
    plan = ExecutionPlan()
    add_node(
        plan,
        "stage.Select",
        outputs={"stream": "event_stream"},
    )
    add_node(
        plan,
        "sink.DatasetSummary",
        role="sink",
        inputs=[("stage.Select", "stream", "target")],
        input_scope="dataset",
        outputs={"artifact": "artifact"},
        params={"when": "dataset_end"},
    )

    boundary = plan_partition_boundary(plan, runtime_registry=boundary_registry())

    stream_spec = next(spec for spec in boundary if spec.output_name == "stream")
    assert stream_spec.node_id == "stage.Select"
    assert stream_spec.kind == "event_stream"
    assert stream_spec.policy == ProductBoundaryPolicy()
    assert stream_spec.reasons == ("dataset_consumer:sink.DatasetSummary",)


def test_partition_end_sink_does_not_retain_its_event_stream() -> None:
    plan = ExecutionPlan()
    add_node(
        plan,
        "stage.Select",
        outputs={"stream": "event_stream"},
    )
    add_node(
        plan,
        "write.skim",
        role="sink",
        inputs=[("stage.Select", "stream", "target")],
        input_scope="global",
        output_scope="global",
        outputs={"artifact": "artifact"},
        params={"when": "partition_end"},
    )

    boundary = plan_partition_boundary(plan, runtime_registry=boundary_registry())

    assert [spec for spec in boundary if spec.kind == "event_stream"] == []


@pytest.mark.parametrize("when", ["dataset_end", "run_end"])
def test_wider_end_sink_retains_event_stream_whatever_its_input_scope(
    when: str,
) -> None:
    plan = ExecutionPlan()
    add_node(
        plan,
        "stage.Select",
        outputs={"stream": "event_stream"},
    )
    add_node(
        plan,
        "write.merged",
        role="sink",
        inputs=[("stage.Select", "stream", "target")],
        input_scope="global",
        output_scope="global",
        outputs={"artifact": "artifact"},
        params={"when": when},
    )

    boundary = plan_partition_boundary(plan, runtime_registry=boundary_registry())

    stream_spec = next(spec for spec in boundary if spec.kind == "event_stream")
    assert stream_spec.reasons == ("global_consumer:write.merged",)
