from __future__ import annotations

from typing import Any, Literal

from hepflow.model.plan import (
    ExecutionPartition,
    ExecutionPlan,
    PlanInputRef,
)
from hepflow.model.products import (
    ProductBoundaryPolicy,
    ProductHandlerEntry,
)
from hepflow.registry.runtime import RuntimeRegistry
from tests.builders import execution_node


def histogram_plan() -> ExecutionPlan:
    plan = ExecutionPlan()
    add_node(plan, "read.events", role="source", outputs={"stream": "event_stream"})
    previous = "read.events"
    for node_id in [
        "stage.ProjectEvents",
        "stage.DefineWeights",
        "stage.DefineBJets",
        "stage.MainSelection",
    ]:
        add_node(
            plan,
            node_id,
            inputs=[(previous, "stream", "stream")],
            outputs={"stream": "event_stream"},
        )
        previous = node_id
    for hist_id in [
        "stage.RecoilHist",
        "stage.HTHist",
        "stage.MHTHist",
        "stage.nJetHist",
        "stage.nBJetHist",
    ]:
        add_node(
            plan,
            hist_id,
            inputs=[(previous, "stream", "stream")],
            outputs={"hist": "histogram"},
        )
    return plan


def add_node(
    plan: ExecutionPlan,
    node_id: str,
    *,
    role: Literal["source", "transform", "observer", "sink"] = "transform",
    inputs: list[tuple[str, str, str]] | None = None,
    outputs: dict[str, str],
    input_scope: Literal["partition", "dataset", "global"] = "partition",
    output_scope: Literal["partition", "dataset", "global"] = "partition",
    params: dict[str, Any] | None = None,
) -> None:
    plan.add_node(
        execution_node(
            node_id,
            role=role,
            impl=node_id,
            inputs=[
                PlanInputRef(
                    node_id=upstream, output_name=output, input_name=input_name
                )
                for upstream, output, input_name in inputs or []
            ],
            outputs=outputs,
            input_scope=input_scope,
            output_scope=output_scope,
            params=dict(params or {}),
        )
    )


def boundary_registry() -> RuntimeRegistry:
    return RuntimeRegistry(
        product_handlers={
            "event_stream": ProductHandlerEntry(),
            "histogram": ProductHandlerEntry(
                boundary=ProductBoundaryPolicy(retain=True, representation="value")
            ),
        }
    )


def toy_partition(index: int = 0) -> ExecutionPartition:
    return ExecutionPartition(
        id=f"events__toy__{index}",
        dataset="toy",
        file="toy://events",
        source="events",
        part=f"0_{index}",
        start=index,
        stop=index + 1,
    )


class Sentinel:
    def __init__(self, name: str) -> None:
        self.name = name
