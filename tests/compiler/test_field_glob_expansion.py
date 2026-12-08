from __future__ import annotations

from typing import Any

import pytest
import yaml
from tests.builders import stage_plan

from hepflow.compiler.hooks.expand_field_glob import expand_field_glob
from hepflow.compiler.hooks.model import ParamCompileHookContext


def _glob_stage(
    fields: list[str],
    *,
    plain: list[str] | None = None,
    op: str = "toy.field_glob",
) -> dict[str, Any]:
    return {
        "id": "Glob",
        "op": op,
        "params": {
            "fields": fields,
            "plain": list(plain or []),
        },
    }


def _scale_stage(stage_id: str, *, source: str, output: str) -> dict[str, Any]:
    return {
        "id": stage_id,
        "op": "toy.scale",
        "params": {"source": source, "output": output},
    }


@pytest.mark.parametrize(
    ("stages", "fields", "expected"),
    [
        ([_glob_stage(["Foo_a"])], ["Foo_a", "Foo_b"], ["Foo_a"]),
        (
            [_glob_stage(["Foo_*"])],
            ["Foo_a", "Bar_a", "Foo_b"],
            ["Foo_a", "Foo_b"],
        ),
        ([_glob_stage(["*"])], ["a", "b", "c"], ["a", "b", "c"]),
        (
            [_glob_stage(["Muon_pt?"])],
            ["Muon_pt1", "Muon_pt10", "Muon_eta", "Muon_pt2"],
            ["Muon_pt1", "Muon_pt2"],
        ),
        (
            [_glob_stage(["Foo_*", "*_pt"])],
            ["Foo_pt", "Foo_eta", "Bar_pt"],
            ["Foo_pt", "Foo_eta", "Bar_pt"],
        ),
        (
            [_glob_stage(["Foo_*"])],
            ["Foo_b", "Foo_a", "Foo_c"],
            ["Foo_b", "Foo_a", "Foo_c"],
        ),
        (
            [
                _scale_stage("Produce", source="pt", output="Foo_upstream"),
                _glob_stage(["Foo_*"]),
            ],
            ["pt", "Foo_source"],
            ["Foo_source", "Foo_upstream"],
        ),
        (
            [
                _scale_stage("UseInferred", source="Inferred_pt", output="Other"),
                _glob_stage(["Inferred_*"]),
            ],
            [],
            ["Inferred_pt"],
        ),
        (
            [
                _scale_stage("UseInferred", source="Inferred_pt", output="Other"),
                _glob_stage(["*_pt"]),
            ],
            ["Auth_pt"],
            ["Auth_pt", "Inferred_pt"],
        ),
    ],
    ids=[
        "exact",
        "star-prefix",
        "star-all",
        "question-mark",
        "overlap-without-duplicates",
        "input-stream-order",
        "upstream-produced",
        "inferred-source",
        "authored-and-inferred",
    ],
)
def test_field_glob_expansion(
    toy_registry: dict[str, Any],
    stages: list[dict[str, Any]],
    fields: list[str],
    expected: list[str],
) -> None:
    plan = stage_plan(toy_registry, stages, fields=fields)

    assert _glob_params(plan) == expected


def test_field_glob_preserves_missing_exact_field(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(toy_registry, [_glob_stage(["Missing_field"])], fields=["Foo_a"])

    assert _glob_params(plan) == ["Missing_field"]
    assert _glob_node(plan).meta["compile_hooks"]["fields"][0]["unmatched"] == []


def test_field_glob_uses_dataset_specific_inferred_source_fields(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            {
                **_scale_stage("UseMC", source="MC_raw", output="MC_other"),
                "applies_to": {"eventtype": "mc"},
            },
            {
                **_scale_stage("UseData", source="Data_raw", output="Data_other"),
                "applies_to": {"eventtype": "data"},
            },
            {
                **_glob_stage(["MC_*"]),
                "id": "GlobMC",
                "applies_to": {"eventtype": "mc"},
            },
            {
                **_glob_stage(["Data_*"]),
                "id": "GlobData",
                "applies_to": {"eventtype": "data"},
            },
        ],
        fields=[],
        datasets=[
            {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
        ],
    )

    assert plan.get_node("stage.GlobMC").params["fields"] == ["MC_raw", "MC_other"]
    assert plan.get_node("stage.GlobData").params["fields"] == [
        "Data_raw",
        "Data_other",
    ]


def test_field_glob_final_source_requirements_are_applied_once(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            _scale_stage("UseInferred", source="Inferred_pt", output="Other"),
            _glob_stage(["Inferred_*"]),
        ],
        fields=[],
    )
    source = plan.get_node("read.events")

    assert source.params["branches"] == ["Inferred_pt"]
    assert source.params["branches"].count("Inferred_pt") == 1
    assert len(_glob_node(plan).meta["compile_hooks"]["fields"]) == 1


def test_field_glob_does_not_match_unrelated_branch_fields(
    toy_registry: dict[str, Any],
) -> None:
    with pytest.warns(UserWarning, match="Branch_\\*"):
        plan = stage_plan(
            toy_registry,
            [
                _scale_stage("ProduceBranch", source="pt", output="Branch_field"),
                {
                    **_glob_stage(["Branch_*"]),
                    "from": "events",
                },
            ],
            fields=["pt"],
        )

    assert _glob_params(plan) == []


def test_field_glob_does_not_match_downstream_produced_fields(
    toy_registry: dict[str, Any],
) -> None:
    with pytest.warns(UserWarning, match="Later_\\*"):
        plan = stage_plan(
            toy_registry,
            [
                _glob_stage(["Later_*"]),
                _scale_stage("ProduceLater", source="pt", output="Later_field"),
            ],
            fields=["pt"],
        )

    assert _glob_params(plan) == []


def test_field_glob_unmatched_pattern_warns_and_expands_to_nothing(
    toy_registry: dict[str, Any],
) -> None:
    with pytest.warns(UserWarning, match="Missing_\\*"):
        plan = stage_plan(toy_registry, [_glob_stage(["Missing_*"])], fields=["pt"])

    assert _glob_params(plan) == []
    assert _glob_node(plan).meta["compile_hooks"]["fields"][0]["unmatched"] == [
        "Missing_*",
    ]


def test_field_glob_multiple_applicability_contexts_use_active_fields(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            {
                **_scale_stage("ProduceMC", source="pt", output="MC_only"),
                "applies_to": {"eventtype": "mc"},
            },
            {
                **_glob_stage(["MC_*"]),
                "id": "ConsumeMC",
                "applies_to": {"eventtype": "mc"},
            },
        ],
        fields=["pt"],
        datasets=[
            {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
        ],
    )

    assert plan.get_node("stage.ConsumeMC").params["fields"] == ["MC_only"]


def test_field_glob_rejects_different_expansions_across_contexts(
    toy_registry: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match="expanded differently"):
        stage_plan(
            toy_registry,
            [
                {
                    **_scale_stage("ProduceMC", source="pt", output="MC_only"),
                    "applies_to": {"eventtype": "mc"},
                },
                {
                    **_glob_stage(["MC_*"]),
                    "id": "ConsumeBoth",
                },
            ],
            fields=["pt"],
            datasets=[
                {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
                {"name": "data", "files": ["data.root"], "eventtype": "data"},
            ],
        )


def test_field_glob_exact_fields_remain_stable_across_contexts(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            {
                **_scale_stage("ProduceMC", source="pt", output="MC_only"),
                "applies_to": {"eventtype": "mc"},
            },
            {
                **_glob_stage(["MC_only"]),
                "id": "ConsumeBoth",
            },
        ],
        fields=["pt"],
        datasets=[
            {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
        ],
    )

    assert plan.get_node("stage.ConsumeBoth").params["fields"] == ["MC_only"]


def test_field_glob_runtime_params_have_no_wildcards(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(toy_registry, [_glob_stage(["Foo_*"])], fields=["Foo_a", "Foo_b"])

    assert plan.get_node("stage.Glob").params["fields"] == ["Foo_a", "Foo_b"]
    assert not any(
        "*" in field for field in plan.get_node("stage.Glob").params["fields"]
    )


def test_plain_list_string_params_without_expand_are_untouched(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [_glob_stage(["Foo_*"], plain=["Foo_*"])],
        fields=["Foo_a"],
    )

    assert plan.get_node("stage.Glob").params["fields"] == ["Foo_a"]
    assert plan.get_node("stage.Glob").params["plain"] == ["Foo_*"]


def test_expansion_is_driven_solely_by_spec_metadata(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [
            {
                "id": "Record",
                "op": "toy.record",
                "params": {"source": ["Foo_*"], "output": "out"},
            }
        ],
        fields=["Foo_a"],
    )

    assert plan.get_node("stage.Record").params["source"] == ["Foo_*"]


def test_compiled_representation_exposes_explicit_matches(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(toy_registry, [_glob_stage(["Foo_*"])], fields=["Foo_a", "Foo_b"])

    assert _glob_node(plan).meta["compile_hooks"]["fields"] == [
        {
            "hook": "flow.expand_field_glob",
            "against": "input.stream",
            "input": ["Foo_*"],
            "output": ["Foo_a", "Foo_b"],
            "unmatched": [],
        }
    ]


def test_field_glob_hook_execution_occurs_once(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(toy_registry, [_glob_stage(["Foo_*"])], fields=["Foo_a"])

    assert len(_glob_node(plan).meta["compile_hooks"]["fields"]) == 1


def test_field_glob_provenance_is_not_compiler_input(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(toy_registry, [_glob_stage(["Foo_*"])], fields=["Foo_a"])

    _glob_node(plan).meta["compile_hooks"]["fields"][0]["input"] = ["Bar_*"]
    assert _glob_node(plan).params["fields"] == ["Foo_a"]


def test_unknown_param_compile_hook_fails_clearly(
    toy_registry: dict[str, Any],
) -> None:
    registry = _registry_with_transform(
        toy_registry,
        "toy.unknown_param_hook",
        "tests.toy_components.transforms:TOY_UNKNOWN_PARAM_HOOK_SPEC",
    )

    with pytest.raises(KeyError, match=r"toy\.missing_param_hook"):
        stage_plan(
            registry,
            [_glob_stage(["Foo_*"], op="toy.unknown_param_hook")],
            fields=["Foo_a"],
        )


def test_malformed_param_compile_hook_declaration_fails_clearly(
    toy_registry: dict[str, Any],
) -> None:
    registry = _registry_with_transform(
        toy_registry,
        "toy.malformed_param_hook",
        "tests.toy_components.transforms:TOY_MALFORMED_PARAM_HOOK_SPEC",
    )

    with pytest.raises(TypeError, match="hooks must be a list"):
        stage_plan(
            registry,
            [_glob_stage(["Foo_*"], op="toy.malformed_param_hook")],
            fields=["Foo_a"],
        )


def test_multiple_param_compile_hooks_run_left_to_right(
    toy_registry: dict[str, Any],
) -> None:
    registry = _registry_with_transform(
        toy_registry,
        "toy.double_field_glob",
        "tests.toy_components.transforms:TOY_DOUBLE_FIELD_GLOB_SPEC",
    )
    plan = stage_plan(
        registry, [_glob_stage(["Foo_*"], op="toy.double_field_glob")], fields=["Foo_a"]
    )

    assert _glob_node(plan).params["fields"] == ["Foo_a"]
    assert [
        record["input"] for record in _glob_node(plan).meta["compile_hooks"]["fields"]
    ] == [["Foo_*"], ["Foo_a"]]


def test_identical_expansions_across_contexts_compile_normally(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(
        toy_registry,
        [_glob_stage(["pt"])],
        fields=["pt"],
        datasets=[
            {"name": "mc", "files": ["mc.root"], "eventtype": "mc"},
            {"name": "data", "files": ["data.root"], "eventtype": "data"},
        ],
    )

    assert _glob_params(plan) == ["pt"]


def test_plan_yaml_contains_no_author_glob_for_expanded_param(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(toy_registry, [_glob_stage(["Foo_*"])], fields=["Foo_a"])

    serialized = yaml.safe_dump(plan.to_dict(), sort_keys=False)

    assert "Foo_*" not in serialized.split("params:", 1)[1].split("outputs:", 1)[0]
    assert "Foo_a" in serialized


def test_compile_hook_provenance_survives_plan_serialization(
    toy_registry: dict[str, Any],
) -> None:
    plan = stage_plan(toy_registry, [_glob_stage(["Foo_*"])], fields=["Foo_a"])

    loaded = yaml.safe_load(yaml.safe_dump(plan.to_dict(), sort_keys=False))

    node = next(item for item in loaded["nodes"] if item["id"] == "stage.Glob")
    assert node["meta"]["compile_hooks"]["fields"][0]["input"] == ["Foo_*"]


def test_expand_field_glob_public_contract_does_not_mutate_context() -> None:
    context = ParamCompileHookContext(input_stream_fields=("Foo_a",))

    result = expand_field_glob(
        value=["Foo_*"],
        options={"against": "input.stream"},
        context=context,
    )

    assert result.value == ["Foo_a"]
    assert context.input_stream_fields == ("Foo_a",)


def _glob_node(plan: Any) -> Any:
    return plan.get_node("stage.Glob")


def _glob_params(plan: Any) -> list[str]:
    return list(_glob_node(plan).params["fields"])


def _registry_with_transform(
    registry: dict[str, Any],
    name: str,
    spec: str,
) -> dict[str, Any]:
    updated = dict(registry)
    transforms = dict(updated.get("transforms") or {})
    transforms[name] = {
        "spec": spec,
        "impl": "tests.toy_components.transforms:run_toy_field_glob",
    }
    updated["transforms"] = transforms
    return updated
