"""Characterise how the engine runs a node: hook order, store and error dispatch.

All six execution paths (a source, a transform, an observer and a partition sink in
``execute_plan_partition``; ``execute_global_side_product_nodes``;
``execute_dataset_sinks``; ``execute_final_nodes``) follow one sequence. The tests pin it
so that the paths can share one implementation.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any, Literal, cast

import pytest

from hepflow.model.plan import ExecutionNode, ExecutionPlan, PlanInputRef
from hepflow.runtime import engine
from hepflow.runtime.hooks.manager import HookManager

Key = tuple[str, str]


class RecordingHooks:
    """Stands in for ``HookManager`` and records every call in order."""

    def __init__(self, events: list[str], *, error_hook: bool = True) -> None:
        self.events = events
        self.error_hook = error_hook

    def partition_start(self, **_: Any) -> None:
        self.events.append("partition_start")

    def partition_end(self, **_: Any) -> None:
        self.events.append("partition_end")

    def dataset_end(self, **_: Any) -> None:
        self.events.append("dataset_end")

    @contextmanager
    def around_node(self, *, node: ExecutionNode, **_: Any) -> Iterator[None]:
        self.events.append(f"around.enter {node.id}")
        try:
            yield
        finally:
            self.events.append(f"around.exit {node.id}")

    def before_node(self, *, node: ExecutionNode, **_: Any) -> None:
        self.events.append(f"before {node.id}")

    def after_node(self, *, node: ExecutionNode, outputs: Any, **_: Any) -> None:
        self.events.append(f"after {node.id} {outputs!r}")

    def has_event(self, name: str) -> bool:
        return self.error_hook and name == "on_node_error"

    def on_node_error(
        self, *, node: ExecutionNode, exc: BaseException, **_: Any
    ) -> None:
        self.events.append(f"error {node.id} {type(exc).__name__}")


def _hooks(events: list[str], *, error_hook: bool = True) -> HookManager:
    return cast(HookManager, RecordingHooks(events, error_hook=error_hook))


def _toy_node(
    node_id: str,
    role: Literal["source", "transform", "observer", "sink"],
    *,
    inputs: tuple[str, ...] = (),
    output_scope: Literal["partition", "dataset", "global"] = "partition",
    when: str | None = None,
    global_transform: bool = False,
) -> ExecutionNode:
    outputs = {} if role == "sink" else {"out": "event_stream"}
    params: dict[str, Any] = {} if when is None else {"when": when}
    if global_transform:
        outputs = {"out": "histogram"}
    return ExecutionNode(
        id=node_id,
        graph_node_id=node_id,
        role=role,
        impl=f"toy.{role}",
        inputs=[
            PlanInputRef(node_id=i, output_name="out", input_name="stream")
            for i in inputs
        ],
        params=params,
        outputs=outputs,
        input_scope="global" if global_transform else "partition",
        output_scope="global" if global_transform else output_scope,
    )


def _toy_plan(*nodes: ExecutionNode) -> ExecutionPlan:
    plan = ExecutionPlan(registry={})
    for node in nodes:
        plan.add_node(node)
    return plan


@pytest.fixture
def operations(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Replace the component runners; ``state['fail']`` names a node whose run raises."""
    state: dict[str, Any] = {"fail": None, "calls": [], "sink_ctx": {}}

    def check(node_name: str) -> None:
        state["calls"].append(node_name)
        if state["fail"] == node_name:
            raise RuntimeError(f"{node_name} failed")

    def run_source(*, source_name: str, params: dict[str, Any], **_: Any) -> Any:
        check(source_name)
        return {"source": True, "params": dict(params)}

    def run_transform(*, transform_name: str, inputs: dict[str, Any], **_: Any) -> Any:
        check(transform_name)
        return {"t": sorted(inputs)}

    def run_observer(*, observer_name: str, **_: Any) -> Any:
        check(observer_name)
        return {"o": True}

    def run_sink_located(
        *, sink_name: str, ctx: dict[str, Any], **_: Any
    ) -> tuple[Any, None]:
        check(sink_name)
        state["sink_ctx"] = {k: ctx.get(k) for k in ("datasets", "x")}
        return {}, None

    monkeypatch.setattr(engine, "run_source", run_source)
    monkeypatch.setattr(engine, "run_transform", run_transform)
    monkeypatch.setattr(engine, "run_observer", run_observer)
    monkeypatch.setattr(engine, "run_sink_located", run_sink_located)
    return state


def _chain() -> ExecutionPlan:
    return _toy_plan(
        _toy_node("src", "source"),
        _toy_node("tr", "transform", inputs=("src",)),
        _toy_node("obs", "observer", inputs=("tr",)),
        _toy_node("sink", "sink", inputs=("tr",), when="partition_end"),
    )


def test_partition_runs_every_role_in_the_same_sequence(
    operations: dict[str, Any],
) -> None:
    events: list[str] = []
    store = engine.execute_plan_partition(
        _chain(),
        ctx={},
        hook_manager=_hooks(events),
    )

    assert events == [
        "partition_start",
        "around.enter src",
        "before src",
        "after src {'source': True, 'params': {}}",
        "around.exit src",
        "around.enter tr",
        "before tr",
        "after tr {'t': ['stream']}",
        "around.exit tr",
        "around.enter obs",
        "before obs",
        "after obs {'o': True}",
        "around.exit obs",
        "around.enter sink",
        "before sink",
        "after sink {}",
        "around.exit sink",
        "partition_end",
    ]
    assert operations["calls"] == [
        "toy.source",
        "toy.transform",
        "toy.observer",
        "toy.sink",
    ]
    assert set(store) == {("src", "out"), ("tr", "out"), ("obs", "out")}


@pytest.mark.parametrize(
    "failing", ["toy.source", "toy.transform", "toy.observer", "toy.sink"]
)
def test_partition_dispatches_the_error_and_reraises(
    operations: dict[str, Any], failing: str
) -> None:
    operations["fail"] = failing
    events: list[str] = []

    with pytest.raises(RuntimeError, match="failed"):
        engine.execute_plan_partition(
            _chain(),
            ctx={},
            hook_manager=_hooks(events),
        )

    node_id = {
        "toy.source": "src",
        "toy.transform": "tr",
        "toy.observer": "obs",
        "toy.sink": "sink",
    }[failing]
    assert events[-2:] == [f"around.exit {node_id}", f"error {node_id} RuntimeError"]
    assert "partition_end" not in events


def test_partition_without_error_hook_prints_and_reraises(
    operations: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    operations["fail"] = "toy.transform"
    with pytest.raises(RuntimeError):
        engine.execute_plan_partition(
            _chain(),
            ctx={},
            hook_manager=_hooks([], error_hook=False),
        )

    assert (
        "Runtime error in node tr: RuntimeError: toy.transform failed"
        in capsys.readouterr().out
    )


def test_partition_skips_other_sink_timings_and_rejects_unsupported_ones(
    operations: dict[str, Any],
) -> None:
    plan = _toy_plan(
        _toy_node("src", "source"),
        _toy_node("a", "sink", inputs=("src",), when="dataset_end"),
        _toy_node("b", "sink", inputs=("src",), when="run_end"),
    )
    engine.execute_plan_partition(plan, ctx={}, hook_manager=_hooks([]))
    assert operations["calls"] == ["toy.source"]

    bad = _toy_plan(
        _toy_node("src", "source"),
        _toy_node("c", "sink", inputs=("src",), when="around_node"),
    )
    with pytest.raises(
        ValueError, match="Unsupported sink execution timing for node 'c'"
    ):
        engine.execute_plan_partition(bad, ctx={}, hook_manager=_hooks([]))


def test_skip_roles_and_initial_values_are_honoured(operations: dict[str, Any]) -> None:
    events: list[str] = []
    store = engine.execute_plan_partition(
        _chain(),
        ctx={},
        hook_manager=_hooks(events),
        skip_roles={"source"},
        initial_values={("src", "out"): {"given": 1}},
    )

    assert operations["calls"] == ["toy.transform", "toy.observer", "toy.sink"]
    assert store[("src", "out")] == {"given": 1}


def test_global_side_products_run_in_the_same_sequence(
    operations: dict[str, Any],
) -> None:
    plan = _toy_plan(
        _toy_node("src", "source"),
        _toy_node("hist", "transform", inputs=("src",), global_transform=True),
    )
    events: list[str] = []

    new = engine.execute_global_side_product_nodes(
        plan,
        ctx={},
        initial_values={("src", "out"): {"given": 1}},
        hook_manager=_hooks(events),
    )

    assert events == [
        "around.enter hist",
        "before hist",
        "after hist {'t': ['stream']}",
        "around.exit hist",
    ]
    assert set(new) == {("hist", "out")}


def test_global_side_products_dispatch_errors_like_the_other_paths(
    operations: dict[str, Any],
) -> None:
    operations["fail"] = "toy.transform"
    plan = _toy_plan(
        _toy_node("src", "source"),
        _toy_node("hist", "transform", inputs=("src",), global_transform=True),
    )
    events: list[str] = []

    with pytest.raises(RuntimeError):
        engine.execute_global_side_product_nodes(
            plan,
            ctx={},
            initial_values={("src", "out"): {"given": 1}},
            hook_manager=_hooks(events),
        )

    assert events == [
        "around.enter hist",
        "before hist",
        "around.exit hist",
        "error hist RuntimeError",
    ]


def test_a_transform_runs_after_node_before_the_store_the_other_roles_after(
    operations: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A transform's ``after_node`` can amend the outputs it is about to store
    (execution modifiers add fields there); the other roles store first."""
    events: list[str] = []
    store_outputs = engine._store_node_outputs

    def recording_store(node_id: str, *args: Any, **kwargs: Any) -> None:
        events.append(f"store {node_id}")
        store_outputs(node_id, *args, **kwargs)

    monkeypatch.setattr(engine, "_store_node_outputs", recording_store)

    engine.execute_plan_partition(_chain(), ctx={}, hook_manager=_hooks(events))

    order = [e.split(" {")[0] for e in events if e.startswith(("store", "after"))]
    assert order == [
        "store src",
        "after src",
        "after tr",
        "store tr",
        "store obs",
        "after obs",
        "store sink",
        "after sink",
    ]


def test_dataset_sinks_pass_the_datasets_in_the_sink_context(
    operations: dict[str, Any],
) -> None:
    plan = _toy_plan(
        _toy_node("src", "source"),
        _toy_node("ds", "sink", inputs=("src",), when="dataset_end"),
        _toy_node("run", "sink", inputs=("src",), when="run_end"),
        _toy_node("part", "sink", inputs=("src",), when="partition_end"),
    )
    plan.context["datasets"] = {"d": {"name": "d"}}
    events: list[str] = []
    store: dict[Key, Any] = {("src", "out"): {"x": 1}}

    out = engine.execute_dataset_sinks(
        plan,
        dataset_name="d",
        dataset_value_store=store,
        ctx={"x": 1},
        hook_manager=_hooks(events),
    )

    assert out is store
    assert events == [
        "around.enter ds",
        "before ds",
        "after ds {}",
        "around.exit ds",
        "dataset_end",
    ]
    assert operations["calls"] == ["toy.sink"]
    assert operations["sink_ctx"] == {"datasets": {"d": {"name": "d"}}, "x": 1}


def test_final_nodes_run_only_run_end_sinks_with_the_plain_context(
    operations: dict[str, Any],
) -> None:
    plan = _toy_plan(
        _toy_node("src", "source"),
        _toy_node("ds", "sink", inputs=("src",), when="dataset_end"),
        _toy_node("run", "sink", inputs=("src",), when="run_end"),
    )
    events: list[str] = []

    engine.execute_final_nodes(
        plan,
        value_store={("src", "out"): {"x": 1}},
        ctx={"x": 1},
        hook_manager=_hooks(events),
    )

    assert events == [
        "around.enter run",
        "before run",
        "after run {}",
        "around.exit run",
    ]
    assert operations["sink_ctx"] == {"datasets": None, "x": 1}


@pytest.mark.parametrize("path", ["dataset", "final"])
def test_sink_paths_dispatch_the_error_and_reraise(
    operations: dict[str, Any], path: str
) -> None:
    operations["fail"] = "toy.sink"
    when = "dataset_end" if path == "dataset" else "run_end"
    plan = _toy_plan(
        _toy_node("src", "source"), _toy_node("k", "sink", inputs=("src",), when=when)
    )
    events: list[str] = []
    hooks = _hooks(events)
    store: dict[Key, Any] = {("src", "out"): {}}

    def run() -> Any:
        if path == "dataset":
            return engine.execute_dataset_sinks(
                plan,
                dataset_name="d",
                dataset_value_store=store,
                ctx={},
                hook_manager=hooks,
            )
        return engine.execute_final_nodes(
            plan, value_store=store, ctx={}, hook_manager=hooks
        )

    with pytest.raises(RuntimeError):
        run()

    assert events[-2:] == ["around.exit k", "error k RuntimeError"]
