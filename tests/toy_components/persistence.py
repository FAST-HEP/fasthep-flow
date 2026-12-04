"""A toy persistence capability: a JSON dict of counts, one payload file."""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, NamedTuple

import pytest

from hepflow.api import compile_workflow_file
from hepflow.model.persistence import (
    PersistenceCapability,
    PersistenceSettings,
    SavedPayload,
    SaveOutcome,
)
from hepflow.model.plan import ExecutionNode, ExecutionPartition, ExecutionPlan
from hepflow.model.products import (
    BoundaryOutputSpec,
    BoundaryProduct,
    ProductHandlerEntry,
)
from hepflow.registry.runtime import RuntimeRegistry
from hepflow.runtime import engine
from hepflow.runtime.persistence.save import persist_boundary_products
from hepflow.runtime.persistence.select import PersistenceSelection
from hepflow.utils import write_yaml


def save_toy_counts(
    value: Any, *, root: Path, params: dict[str, Any], identity: dict[str, Any]
) -> SaveOutcome:
    root.mkdir(parents=True, exist_ok=True)
    (root / "counts.json").write_text(
        json.dumps(value, sort_keys=True, indent=params.get("indent")),
        encoding="utf-8",
    )
    return SaveOutcome(payloads=(SavedPayload("counts.json", role="data"),))


def load_toy_counts(
    root: Path,
    payloads: Sequence[Path],
    *,
    params: dict[str, Any],
    variant: str | None,
    locator: str | None,
) -> Any:
    return json.loads(Path(payloads[0]).read_text(encoding="utf-8"))


def load_echo_params(
    root: Path,
    payloads: Sequence[Path],
    *,
    params: dict[str, Any],
    variant: str | None,
    locator: str | None,
) -> Any:
    """Return the value together with the load params it was called with."""
    return {
        "value": json.loads(Path(payloads[0]).read_text(encoding="utf-8")),
        "params": dict(params),
        "variant": variant,
    }


def toy_capability(**overrides: Any) -> PersistenceCapability:
    fields: dict[str, Any] = {
        "name": "toy.counts",
        "version": "1",
        "kind": "histogram",
        "container": "json",
        "payload_roles": ("data",),
        "fidelity": "exact",
        "save": save_toy_counts,
        "load": load_echo_params,
        "variants": (),
        "params": {"save": {"indent": 2}, "load": {"scale": 1}},
    }
    fields.update(overrides)
    return PersistenceCapability(**fields)


def registry_with(*capabilities: PersistenceCapability) -> RuntimeRegistry:
    handlers: dict[str, ProductHandlerEntry] = {}
    for capability in capabilities:
        entry = handlers.get(capability.kind, ProductHandlerEntry())
        handlers[capability.kind] = ProductHandlerEntry(
            persistence={**entry.persistence, capability.name: capability}
        )
    return RuntimeRegistry(product_handlers=handlers)


def publish_toy_set(
    tmp_path: Path, capability: PersistenceCapability | None = None
) -> Path:
    capability = capability or toy_capability()
    product = BoundaryProduct(
        node_id="stage.Fill",
        output_name="hist",
        kind="histogram",
        dataset="Zmumu",
        partition_id="p0",
        representation="persist",
        value={"entries": 3},
    )
    selection = PersistenceSelection(persisted={product.key(): capability})
    [saved] = persist_boundary_products(
        [product],
        selection,
        plan=ExecutionPlan(),
        settings=PersistenceSettings(mode="all"),
        outdir=tmp_path,
    )
    return Path(saved.metadata["persisted"])


TOY = "tests.toy_components.persistence"
KIND_CFG = {
    "persistence": {
        "formats": {
            "toy.counts": {
                "version": "1",
                "container": "json",
                "payload_roles": ["data"],
                "fidelity": "exact",
                "save": f"{TOY}:save_toy_counts",
                "load": f"{TOY}:load_toy_counts",
            }
        }
    }
}


def persistence_workflow(
    toy_workflow: dict[str, Any], persistence: dict[str, Any] | None
) -> Any:
    execution: dict[str, Any] = {"persistence": persistence} if persistence else {}
    return {
        **toy_workflow,
        "data": {
            "datasets": [{"name": "toydata", "files": ["toy://events"], "nevents": 4}]
        },
        "execution": execution,
        "registry": {
            **toy_workflow["registry"],
            "product_handlers": {
                "histogram": {
                    "boundary": {"retain": True, "representation": "value"},
                    "combine": "tests.toy_components.transforms:combine_toy_histograms",
                    "merge": "tests.toy_components.transforms:merge_toy_histograms",
                    **KIND_CFG,
                }
            },
        },
        "analysis": {
            "stages": [
                {"id": "RecoilHist", "op": "hep.hist", "params": {"name": "recoil"}}
            ]
        },
    }


#: Persistence blocks the tests keep writing: save every product; save and reuse on restart.
ALL = {"mode": "all"}
REUSE = {"mode": "all", "reuse": True}


class Run(NamedTuple):
    """What ``compile_and_run`` produced: the plan, the run context and the partition results."""

    plan: ExecutionPlan
    ctx: dict[str, Any]
    results: Any


def write_persistence_workflow(
    toy_workflow: dict[str, Any],
    tmp_path: Path,
    persistence: dict[str, Any] | None = None,
) -> Path:
    """``tmp_path/workflow.yaml``: the persistence toy workflow with ``persistence`` settings."""
    path = tmp_path / "workflow.yaml"
    write_yaml(persistence_workflow(toy_workflow, persistence), path)
    return path


def compile_and_run(
    workflow: Path,
    build: Path,
    *,
    chunk_size: int = 2,
    alter: Callable[[ExecutionPlan], None] | None = None,
) -> Run:
    """Compile ``workflow`` into ``build`` and run every partition locally.

    ``alter`` may change the compiled plan before it runs (a restart with a different plan).
    """
    plan = compile_workflow_file(workflow, outdir=build, chunk_size=chunk_size)
    if alter is not None:
        alter(plan)
    ctx: dict[str, Any] = {"outdir": str(build)}
    results = engine.execute_plan_locally(plan, ctx=ctx, partitions=plan.partitions)
    return Run(plan, ctx, results)


def count_partition_runs(
    monkeypatch: pytest.MonkeyPatch, fail_on: int | None = None
) -> list[str]:
    """Record the id of every partition the engine runs; the ``fail_on``-th one raises ``killed``."""
    calls: list[str] = []
    real = engine.execute_plan_partition

    def counting(plan: Any, *, ctx: dict[str, Any], **kwargs: Any) -> Any:
        calls.append(ctx["partition"]["id"])
        if fail_on is not None and len(calls) == fail_on:
            raise RuntimeError("killed")
        return real(plan, ctx=ctx, **kwargs)

    monkeypatch.setattr(engine, "execute_plan_partition", counting)
    return calls


def histogram_plan(*outputs: str) -> ExecutionPlan:
    plan = ExecutionPlan()
    for name in outputs:
        plan.add_node(
            ExecutionNode(
                id=f"stage.{name}",
                graph_node_id=f"stage.{name}",
                role="transform",
                impl="hep.hist",
                outputs={"hist": "histogram"},
            )
        )
    return plan


def toy_partition() -> ExecutionPartition:
    return ExecutionPartition(
        id="events__toy__0",
        dataset="toy",
        file="toy://events",
        source="events",
        part="0_0",
        start=0,
        stop=2,
    )


def histogram_spec(name: str) -> BoundaryOutputSpec:
    return BoundaryOutputSpec(
        node_id=f"stage.{name}", output_name="hist", kind="histogram"
    )


def histogram_product(name: str, partition: ExecutionPartition) -> BoundaryProduct:
    return BoundaryProduct(
        node_id=f"stage.{name}",
        output_name="hist",
        kind="histogram",
        dataset=partition.dataset,
        partition_id=partition.id,
        representation="persist",
        value={"entries": 1},
    )


def publish_two(tmp_path: Path, plan: ExecutionPlan) -> tuple[Any, Any, Any]:
    capability = toy_capability()
    partition = toy_partition()
    products = [histogram_product("A", partition), histogram_product("B", partition)]
    selection = PersistenceSelection(
        persisted={product.key(): capability for product in products}
    )
    settings = PersistenceSettings(mode="all", reuse=True)
    persist_boundary_products(
        products,
        selection,
        plan=plan,
        settings=settings,
        outdir=tmp_path,
    )
    return partition, selection, settings
