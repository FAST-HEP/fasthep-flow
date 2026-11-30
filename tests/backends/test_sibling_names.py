"""Names a sibling package (fasthep-distributed) imports are public and behave as documented."""

from __future__ import annotations

from hepflow.backends.local import store_outputs_summary
from hepflow.runtime.config import runtime_execution_with_overrides


def test_store_outputs_summary_lists_each_output_sorted_with_its_type() -> None:
    store = {("stage.b", "hist"): 1.5, ("stage.a", "stream"): [1, 2]}

    assert store_outputs_summary(store) == [
        {"node": "stage.a", "port": "stream", "type": "list"},
        {"node": "stage.b", "port": "hist", "type": "float"},
    ]


def test_store_outputs_summary_of_an_empty_store_is_empty() -> None:
    assert store_outputs_summary({}) == []


def test_runtime_execution_takes_the_backend_and_strategy_override() -> None:
    execution = runtime_execution_with_overrides(
        {"backend": "local", "strategy": "default"},
        backend="dask.local",
        strategy=None,
        scheduler=None,
        workers=None,
    )

    assert (execution["backend"], execution["strategy"]) == ("dask", "local")


def test_runtime_execution_takes_the_scheduler_and_worker_count() -> None:
    execution = runtime_execution_with_overrides(
        None, backend=None, strategy=None, scheduler="tcp://host:8786", workers=3
    )

    assert execution["config"]["scheduler"] == "tcp://host:8786"
    assert execution["config"]["n_workers"] == 3


def test_runtime_execution_without_overrides_keeps_the_plan_values() -> None:
    plain = runtime_execution_with_overrides(
        {"backend": "local"}, backend=None, strategy=None, scheduler=None, workers=None
    )

    assert plain["backend"] == "local"
