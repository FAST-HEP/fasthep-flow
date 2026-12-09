from __future__ import annotations

from hypothesis import given
from hypothesis import strategies as st
from tests.boundary_helpers import add_node
from tests.strategies import entry_counts
from tests.toy_components import products as toy_products

from hepflow.model.plan import ExecutionPlan
from hepflow.model.products import ProductBoundaryPolicy, ProductHandlerEntry
from hepflow.registry.runtime import RuntimeRegistry
from hepflow.runtime.boundary import ProductAccumulator

KEY = ("stage.RecoilHist", "hist")


def _accumulator() -> ProductAccumulator:
    plan = ExecutionPlan()
    add_node(plan, KEY[0], outputs={KEY[1]: "histogram"})
    registry = RuntimeRegistry(
        product_handlers={
            "histogram": ProductHandlerEntry(
                combine=toy_products.combine_toy_histograms,
                merge=toy_products.merge_toy_histograms,
                boundary=ProductBoundaryPolicy(retain=True, representation="value"),
            )
        }
    )
    return ProductAccumulator(plan, runtime_registry=registry, dataset_name="toy")


@given(counts=entry_counts, data=st.data())
def test_accumulated_histogram_is_independent_of_arrival_order(
    counts: list[int], data: st.DataObject
) -> None:
    in_order = _accumulator()
    for count in counts:
        in_order.add_value_store({KEY: {"entries": count}})
    shuffled = _accumulator()
    for count in data.draw(st.permutations(counts)):
        shuffled.add_value_store({KEY: {"entries": count}})

    assert in_order.finalize() == shuffled.finalize() == {KEY: {"entries": sum(counts)}}
