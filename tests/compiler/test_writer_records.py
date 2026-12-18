from __future__ import annotations

from typing import Any

from tests.builders import plan_from, source_workflow, stage_doc


def _writer_plan(
    registry: dict[str, Any], write: dict[str, Any], **datasets: Any
) -> Any:
    workflow = source_workflow(
        registry,
        [{"name": "dy", "files": ["a.root"], "eventtype": "mc"}],
        branches=["pt", "eta"],
        analysis={
            "stages": [
                stage_doc(
                    "Scale",
                    "toy.scale",
                    {"source": "pt", "output": "pt2"},
                    write=[write],
                )
            ]
        },
    )
    return plan_from(workflow)


def _writers(plan: Any) -> dict[str, Any]:
    return plan.data_flow["writers"]


def test_writer_record_has_the_claim_table_and_fields(
    toy_registry: dict[str, Any],
) -> None:
    plan = _writer_plan(
        toy_registry,
        {
            "kind": "toy.write_counted",
            "path": "skims/x.json",
            "when": "partition_end",
            "tree": "Events",
        },
    )

    (record,) = _writers(plan).values()

    assert record["claim"] == "artifacts/files/skims/x/{dataset}/{part}.json"
    assert record["table"] == "Events"
    assert {"pt", "pt2"} <= set(record["fields"])
    assert record["patterns"] == []


def test_claim_of_a_path_with_fields_is_used_as_written(
    toy_registry: dict[str, Any],
) -> None:
    plan = _writer_plan(
        toy_registry,
        {"kind": "toy.write", "path": "{dataset}/{part}.json", "when": "partition_end"},
    )

    (record,) = _writers(plan).values()

    assert record["claim"] == "artifacts/files/{dataset}/{part}.json"
    assert record["table"] is None


def test_keep_decides_the_fields_and_patterns_are_listed_apart(
    toy_registry: dict[str, Any],
) -> None:
    plan = _writer_plan(
        toy_registry,
        {
            "kind": "toy.write",
            "path": "out.json",
            "when": "partition_end",
            "keep": ["pt", "Muon_*"],
        },
    )

    (record,) = _writers(plan).values()

    assert record["fields"] == ["pt"]
    assert record["patterns"] == ["Muon_*"]


def test_generated_names_come_from_the_spec_and_follow_its_when_mapping(
    toy_registry: dict[str, Any],
) -> None:
    base = {"kind": "toy.write_counted", "path": "a.json", "when": "partition_end"}

    plain = next(iter(_writers(_writer_plan(toy_registry, base)).values()))
    shared = next(
        iter(
            _writers(
                _writer_plan(toy_registry, {**base, "shared_counters": True})
            ).values()
        )
    )

    assert plain["generated"] == ["n{field}"]
    assert shared["generated"] == ["n{field}", "n{collection}"]


def test_a_writer_whose_spec_declares_nothing_generates_nothing(
    toy_registry: dict[str, Any],
) -> None:
    plan = _writer_plan(
        toy_registry,
        {"kind": "toy.write", "path": "a.json", "when": "partition_end"},
    )

    (record,) = _writers(plan).values()

    assert record["generated"] == []


def test_the_record_is_kept_in_the_plan_and_input_fields_are_not(
    toy_registry: dict[str, Any],
) -> None:
    plan = _writer_plan(
        toy_registry,
        {"kind": "toy.write", "path": "a.json", "when": "partition_end"},
    )

    assert "writers" in plan.data_flow
    assert "input_fields_by_node" not in plan.data_flow
