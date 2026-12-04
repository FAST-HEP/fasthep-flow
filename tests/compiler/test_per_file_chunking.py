from __future__ import annotations

from typing import Any

import pytest
from tests.builders import plan_from, source_workflow

from hepflow.compiler.normalize import normalize_workflow


def _sample_workflow(
    registry: dict[str, Any], dataset: dict[str, Any]
) -> dict[str, Any]:
    return source_workflow(registry, [{"name": "sample", **dataset}])


def _ranges(plan: Any) -> list[tuple[str, int | None, int | None]]:
    return [(p.part, p.start, p.stop) for p in plan.partitions]


def test_chunks_follow_each_files_own_event_count(toy_registry: dict[str, Any]) -> None:
    workflow = _sample_workflow(
        toy_registry,
        {"files": ["a.root", "b.root"], "nevents": 17, "file_nevents": [10, 7]},
    )

    plan = plan_from(workflow, chunk_size=5)

    assert _ranges(plan) == [
        ("0_0", 0, 5),
        ("0_1", 5, 10),
        ("1_0", 0, 5),
        ("1_1", 5, 7),
    ]


def test_chunking_multi_file_dataset_without_file_counts_is_an_error(
    toy_registry: dict[str, Any],
) -> None:
    workflow = _sample_workflow(
        toy_registry, {"files": ["a.root", "b.root"], "nevents": 17}
    )

    with pytest.raises(ValueError, match="file_nevents"):
        plan_from(workflow, chunk_size=5)


def test_single_file_dataset_keeps_using_dataset_nevents(
    toy_registry: dict[str, Any],
) -> None:
    workflow = _sample_workflow(toy_registry, {"files": ["a.root"], "nevents": 12})

    plan = plan_from(workflow, chunk_size=5)

    assert _ranges(plan) == [("0_0", 0, 5), ("0_1", 5, 10), ("0_2", 10, 12)]


def test_file_nevents_must_match_the_number_of_files(
    toy_registry: dict[str, Any],
) -> None:
    workflow = _sample_workflow(
        toy_registry, {"files": ["a.root", "b.root"], "file_nevents": [10]}
    )

    with pytest.raises(ValueError, match="file_nevents"):
        normalize_workflow(workflow)


def test_unchunked_partitions_use_the_files_own_event_count(
    toy_registry: dict[str, Any],
) -> None:
    workflow = _sample_workflow(
        toy_registry,
        {"files": ["a.root", "b.root"], "nevents": 17, "file_nevents": [10, 7]},
    )

    plan = plan_from(workflow)

    assert _ranges(plan) == [("0_0", 0, 10), ("1_0", 0, 7)]


def test_legacy_partition_dictionaries_stay_unchanged(
    toy_registry: dict[str, Any],
) -> None:
    workflow = _sample_workflow(
        toy_registry,
        {"files": ["a.root", "b.root"], "file_nevents": [6, 3]},
    )

    plan = plan_from(workflow, chunk_size=5)

    assert [partition.to_dict() for partition in plan.partitions] == [
        {
            "id": "events__sample__0_0",
            "dataset": "sample",
            "file": "a.root",
            "source": "events",
            "part": "0_0",
            "start": 0,
            "stop": 5,
        },
        {
            "id": "events__sample__0_1",
            "dataset": "sample",
            "file": "a.root",
            "source": "events",
            "part": "0_1",
            "start": 5,
            "stop": 6,
        },
        {
            "id": "events__sample__1_0",
            "dataset": "sample",
            "file": "b.root",
            "source": "events",
            "part": "1_0",
            "start": 0,
            "stop": 3,
        },
    ]


def test_dataset_chunk_size_drives_actual_plan_partitions(
    toy_registry: dict[str, Any],
) -> None:
    workflow = _sample_workflow(
        toy_registry,
        {"files": ["a.root"], "nevents": 12, "chunk_size": 5},
    )

    plan = plan_from(workflow)

    assert _ranges(plan) == [("0_0", 0, 5), ("0_1", 5, 10), ("0_2", 10, 12)]


def test_dataset_chunk_size_overrides_workflow_chunk_size_in_actual_plan(
    toy_registry: dict[str, Any],
) -> None:
    workflow = {
        **_sample_workflow(
            toy_registry,
            {"files": ["a.root"], "nevents": 12, "chunk_size": 5},
        ),
        "execution": {"partitioning": {"chunk_size": 3}},
    }

    plan = plan_from(workflow)

    assert _ranges(plan) == [("0_0", 0, 5), ("0_1", 5, 10), ("0_2", 10, 12)]
