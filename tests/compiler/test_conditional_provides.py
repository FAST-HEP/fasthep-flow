from __future__ import annotations

from typing import Any

from tests.builders import plan_from, source_workflow, stage_doc

from hepflow.compiler.dependency_rules import parse_component_data_dependencies
from hepflow.model.data_flow import DependencyContext


def _writer_fields(registry: dict[str, Any], stages: list[dict[str, Any]]) -> set[str]:
    last = stages[-1]
    last["write"] = [{"kind": "toy.write", "path": "o.json", "when": "partition_end"}]
    workflow = source_workflow(
        registry,
        [{"name": "dy", "files": ["a.root"], "eventtype": "mc"}],
        branches=["Flat_pt", "pt"],
        analysis={"stages": stages},
    )
    (record,) = plan_from(workflow).data_flow["writers"].values()
    return set(record["fields"])


def _collect(stage: str, source: str, output: str) -> dict[str, Any]:
    return stage_doc(stage, "toy.collect", {"source": source, "output": output})


def test_the_bare_output_is_not_provided_for_a_flat_input(
    toy_registry: dict[str, Any],
) -> None:
    fields = _writer_fields(toy_registry, [_collect("A", "Flat", "Out")])

    assert "Out_pt" in fields
    assert "Out" not in fields


def test_the_bare_output_is_provided_when_the_input_holds_the_bare_source(
    toy_registry: dict[str, Any],
) -> None:
    first = stage_doc("Make", "toy.scale", {"source": "pt", "output": "Rec"})
    fields = _writer_fields(toy_registry, [first, _collect("A", "Rec", "Out")])

    assert {"Rec", "Out", "Out_pt"} <= fields


def test_a_chain_of_flat_inputs_never_gains_a_bare_name(
    toy_registry: dict[str, Any],
) -> None:
    fields = _writer_fields(
        toy_registry,
        [_collect("A", "Flat", "Mid"), _collect("B", "Mid", "Out")],
    )

    assert {"Mid_pt", "Out_pt"} <= fields
    assert not {"Mid", "Out"} & fields


def test_a_conditional_rule_is_kept_out_of_the_unconditional_symbols() -> None:
    spec = {
        "name": "x.collect",
        "kind": "transform",
        "params": {"source": {}, "output": {}},
        "provides": {
            "symbols": [
                {
                    "from": "params.output",
                    "kind": "field_list",
                    "when_input_has": "params.source",
                }
            ]
        },
    }
    ctx = DependencyContext(
        known_functions=set(), known_constants=set(), context_symbols=set()
    )

    deps = parse_component_data_dependencies(
        spec=spec, params={"source": "A", "output": "B"}, dep_ctx=ctx
    )

    assert deps.produces == set()
    assert deps.produces_if_input == {"B": "A"}
