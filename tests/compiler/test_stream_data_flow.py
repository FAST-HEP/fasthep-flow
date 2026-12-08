from __future__ import annotations

from copy import deepcopy
from typing import Any

import pytest
from tests.builders import scale_doc, stage_doc, stage_plan, toy_source


def test_same_visible_field_name_on_independent_streams_is_scoped(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc("BranchA", source="raw_a", output="Jet_pt", from_="events"),
            scale_doc("BranchB", source="raw_b", output="Jet_pt", from_="events"),
        ],
        fields=[],
    )

    assert plan.data_flow["required_sources"]["events"]["branches"] == [
        "raw_a",
        "raw_b",
    ]
    assert plan.data_flow["origins"]["Jet_pt"]["kind"] == "stream_scoped"
    assert {
        item["node"] for item in plan.data_flow["origins"]["Jet_pt"]["origins"]
    } == {"stage.BranchA", "stage.BranchB"}


def test_consumer_resolves_field_against_actual_upstream_stream(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc("BranchA", source="raw_a", output="Shared_pt", from_="events"),
            scale_doc(
                "UseBranchA", source="Shared_pt", output="A_used", from_="BranchA"
            ),
        ],
        fields=[],
    )

    assert plan.data_flow["required_sources"]["events"]["branches"] == ["raw_a"]
    assert plan.data_flow["origins"]["A_used"] == {
        "kind": "produced",
        "node": "stage.UseBranchA",
    }


def test_sibling_branch_field_does_not_satisfy_requirement(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc("BranchA", source="raw_a", output="Sibling_only", from_="events"),
            scale_doc(
                "BranchB", source="Sibling_only", output="B_used", from_="events"
            ),
        ],
        fields=[],
    )

    assert plan.data_flow["required_sources"]["events"]["branches"] == [
        "Sibling_only",
        "raw_a",
    ]


def test_input_stream_glob_uses_actual_upstream_stream(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc("BranchA", source="raw_a", output="BranchA_pt", from_="events"),
            scale_doc("BranchB", source="raw_b", output="BranchB_pt", from_="events"),
            stage_doc(
                "GlobA", "toy.field_glob", {"fields": ["Branch*_pt"]}, from_="BranchA"
            ),
        ],
        fields=[],
    )

    assert plan.get_node("stage.GlobA").params["fields"] == ["BranchA_pt"]


def test_dataset_specific_streams_remain_isolated(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            stage_doc(
                "MCBranch",
                "toy.scale",
                {"source": "mc_raw", "output": "context_pt"},
                applies_to={"eventtype": "mc"},
            ),
            stage_doc(
                "DataBranch",
                "toy.scale",
                {"source": "data_raw", "output": "context_pt"},
                applies_to={"eventtype": "data"},
            ),
        ],
        fields=[],
        datasets=[
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
            {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
        ],
    )

    assert plan.data_flow["required_sources_by_dataset"] == {
        "data": {"events": {"data": ["data_raw"], "branches": ["data_raw"]}},
        "mc": {"events": {"data": ["mc_raw"], "branches": ["mc_raw"]}},
    }


def test_source_establishes_symbolic_lineage(toy_registry: dict[str, Any]) -> None:
    plan = stage_plan(toy_registry, [], fields=["pt"])

    assert _lineage(plan, "read.events") == "source:read.events:stream"


def test_preserving_transform_chain_retains_source_lineage(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc("Scale", source="pt", output="scaled_pt"),
            stage_doc(
                "Record", "toy.record", {"source": "scaled_pt", "output": "recorded_pt"}
            ),
        ],
        fields=["pt"],
    )

    assert _lineage(plan, "stage.Scale") == _lineage(plan, "read.events")
    assert _lineage(plan, "stage.Record") == _lineage(plan, "read.events")


def test_sibling_branches_from_one_stream_share_lineage(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc("BranchA", source="a", output="a_out", from_="events"),
            scale_doc("BranchB", source="b", output="b_out", from_="events"),
        ],
        fields=["a", "b"],
    )

    assert _lineage(plan, "stage.BranchA") == _lineage(plan, "read.events")
    assert _lineage(plan, "stage.BranchB") == _lineage(plan, "read.events")


def test_independent_sources_do_not_share_lineage(toy_registry: dict[str, Any]) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc("UseEvents", source="pt", output="events_pt", from_="events"),
            scale_doc("UseOther", source="pt", output="other_pt", from_="other"),
        ],
        fields=[],
        sources={
            "events": toy_source(["pt"]),
            "other": toy_source(["pt"]),
        },
    )

    assert _lineage(plan, "read.events") != _lineage(plan, "read.other")
    assert _lineage(plan, "stage.UseEvents") == _lineage(plan, "read.events")
    assert _lineage(plan, "stage.UseOther") == _lineage(plan, "read.other")


def test_field_names_do_not_determine_lineage(toy_registry: dict[str, Any]) -> None:
    plan = stage_plan(
        toy_registry,
        [
            scale_doc(
                "EventsSharedName", source="pt", output="Shared_pt", from_="events"
            ),
            scale_doc(
                "OtherSharedName", source="pt", output="Shared_pt", from_="other"
            ),
        ],
        fields=[],
        sources={
            "events": toy_source(["pt"]),
            "other": toy_source(["pt"]),
        },
    )

    assert _lineage(plan, "stage.EventsSharedName") != _lineage(
        plan,
        "stage.OtherSharedName",
    )


def test_spec_can_request_new_event_stream_lineage(
    toy_registry: dict[str, Any],
) -> None:
    registry = deepcopy(toy_registry)
    registry["transforms"]["toy.new_lineage"] = {
        "spec": "tests.toy_components.transforms:TOY_NEW_LINEAGE_SPEC",
        "impl": "tests.toy_components.transforms:run_toy_scale",
    }
    plan = stage_plan(
        registry,
        [
            scale_doc("Preserve", source="pt", output="preserved_pt"),
            stage_doc(
                "NewLineage",
                "toy.new_lineage",
                {"source": "preserved_pt", "output": "new_pt"},
            ),
            stage_doc(
                "After", "toy.record", {"source": "new_pt", "output": "after_pt"}
            ),
        ],
        fields=["pt"],
    )

    assert _lineage(plan, "stage.Preserve") == _lineage(plan, "read.events")
    assert _lineage(plan, "stage.NewLineage") == "stream:stage.NewLineage:stream"
    assert _lineage(plan, "stage.After") == _lineage(plan, "stage.NewLineage")


@pytest.mark.parametrize(
    ("branches", "aliases"),
    [
        (["a", "b"], ["left", "right"]),
        (["a", "b", "c"], ["left", "middle", "right"]),
    ],
    ids=["two", "many"],
)
def test_require_equal_lineage_accepts_equal_inputs(
    toy_registry: dict[str, Any], branches: list[str], aliases: list[str]
) -> None:
    stages = [
        scale_doc(
            f"Branch{name.upper()}", source=name, output=f"{name}_out", from_="events"
        )
        for name in branches
    ]
    merge = stage_doc(
        "Merge",
        "hep.merge_fields",
        from_=[
            {"node": f"Branch{name.upper()}", "as": alias}
            for name, alias in zip(branches, aliases, strict=True)
        ],
    )

    plan = stage_plan(
        _registry_with_merge(toy_registry), [*stages, merge], fields=branches
    )

    assert _lineage(plan, "stage.Merge") == _lineage(plan, "read.events")


def test_require_equal_lineage_rejects_incompatible_inputs(
    toy_registry: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match="incompatible event-stream lineages"):
        stage_plan(
            _registry_with_merge(toy_registry),
            [
                scale_doc("UseEvents", source="pt", output="events_pt", from_="events"),
                scale_doc("UseOther", source="pt", output="other_pt", from_="other"),
                stage_doc(
                    "Merge",
                    "hep.merge_fields",
                    from_=[
                        {"node": "UseEvents", "as": "left"},
                        {"node": "UseOther", "as": "right"},
                    ],
                ),
            ],
            fields=[],
            sources={
                "events": toy_source(["pt"]),
                "other": toy_source(["pt"]),
            },
        )


def test_require_equal_lineage_accepts_single_input(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        _registry_with_merge(toy_registry),
        [
            scale_doc("BranchA", source="pt", output="a_out"),
            stage_doc(
                "Merge", "hep.merge_fields", from_=[{"node": "BranchA", "as": "left"}]
            ),
        ],
        fields=["pt"],
    )

    assert _lineage(plan, "stage.Merge") == _lineage(plan, "read.events")


def test_multi_input_preserve_uses_primary_input_without_equal_lineage_check(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        _registry_with_merge(toy_registry, spec="preserve"),
        [
            scale_doc(
                "UseEvents", source="same_name", output="Shared_pt", from_="events"
            ),
            scale_doc(
                "UseOther", source="same_name", output="Shared_pt", from_="other"
            ),
            stage_doc(
                "Merge",
                "hep.merge_fields",
                from_=[
                    {"node": "UseEvents", "as": "primary"},
                    {"node": "UseOther", "as": "secondary"},
                ],
            ),
        ],
        fields=[],
        sources={
            "events": toy_source(["same_name"]),
            "other": toy_source(["same_name"]),
        },
    )

    assert _lineage(plan, "stage.Merge") == _lineage(plan, "stage.UseEvents")
    assert _lineage(plan, "stage.Merge") != _lineage(plan, "stage.UseOther")


def _registry_with_merge(
    registry: dict[str, Any],
    *,
    spec: str = "require_equal",
) -> dict[str, Any]:
    registry = deepcopy(registry)
    spec_name = (
        "TOY_PRESERVE_MERGE_FIELDS_SPEC"
        if spec == "preserve"
        else "TOY_MERGE_FIELDS_SPEC"
    )
    registry["transforms"]["hep.merge_fields"] = {
        "spec": f"tests.toy_components.transforms:{spec_name}",
        "impl": "tests.toy_components.transforms:run_toy_merge_fields",
    }
    return registry


def _lineage(plan: Any, node_id: str) -> str:
    return plan.data_flow["_stream_lineage"][f"{node_id}:stream"]["identity"]
