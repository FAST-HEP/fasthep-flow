"""Pin what each ``requires.symbols`` rule kind reads from a spec, before the rule code is reshaped."""

from __future__ import annotations

from typing import Any

import pytest

from hepflow.compiler.dependency_rules import parse_component_data_dependencies
from hepflow.model.data_flow import DependencyContext

DEP_CTX = DependencyContext(
    known_functions={"sum"}, known_constants={"pi"}, context_symbols={"lumi"}
)


def _consumes(rules: list[dict[str, Any]], params: dict[str, Any]) -> set[str]:
    spec = {
        "name": "toy.rules",
        "kind": "transform",
        "params": {"default_expr": {"default": "x_default + 1"}},
        "requires": {"symbols": rules},
    }
    return set(
        parse_component_data_dependencies(
            spec=spec, params=params, dep_ctx=DEP_CTX
        ).consumes
    )


CASES: list[tuple[str, list[dict[str, Any]], dict[str, Any], set[str]]] = [
    (
        "expr",
        [{"kind": "expr", "from": "params.expr"}],
        {"expr": "pt * pi + lumi + sum(eta)"},
        {"pt", "eta"},
    ),
    (
        "expr_or_field",
        [{"kind": "expr_or_field", "from": "params.value"}],
        {"value": "mass"},
        {"mass"},
    ),
    (
        "expr_default_from_spec",
        [{"kind": "expr", "from": "params.default_expr"}],
        {},
        {"x_default"},
    ),
    (
        "field_list_str_list_and_mapping",
        [
            {"kind": "field_list", "from": "params.a"},
            {"kind": "field_list", "from": "params.b.*"},
        ],
        {"a": ["pt", "eta"], "b": {"k1": "phi", "k2": ["mass"]}},
        {"pt", "eta", "phi", "mass"},
    ),
    (
        "field_prefix_literal_suffixes",
        [
            {
                "kind": "field_prefix",
                "from": "params.src",
                "suffixes": ["pt", "eta"],
            }
        ],
        {"src": ["muon", "electron"]},
        {"muon_pt", "muon_eta", "electron_pt", "electron_eta"},
    ),
    (
        "field_prefix_suffixes_from_minus_exclude",
        [
            {
                "kind": "field_prefix",
                "from": "params.src",
                "suffixes_from": "params.sfx",
                "exclude_suffixes_from": "params.skip",
            }
        ],
        {"src": "jet", "sfx": ["pt", "eta", "phi"], "skip": ["phi"]},
        {"jet_pt", "jet_eta"},
    ),
    (
        "relative_expr",
        [
            {
                "kind": "relative_expr",
                "from": "params.expr",
                "prefix_from": "params.prefix",
            }
        ],
        {"expr": ["pt > 10"], "prefix": "jet"},
        {"jet_pt"},
    ),
    (
        "scoped_expr_prefix_symbols",
        [
            {
                "kind": "scoped_expr",
                "from": "params.expr",
                "symbol_prefixes": ["obj_"],
                "prefixes_from": "params.prefixes",
                "allowed": ["n"],
                "dependency": "none",
            }
        ],
        {"expr": "obj_pt > n", "prefixes": ["jet"]},
        {"jet_pt"},
    ),
    (
        "cutflow_steps_cuts_and_reduce",
        [{"kind": "cutflow", "from": "params.selection"}],
        {
            "selection": {
                "g1": ["pt > 20", {"expr": "eta < 2", "reduce": {"over": "phi"}}],
                "g2": {"steps": ["mass > 1"]},
                "g3": {"cuts": [{"expr": "njet > 0"}]},
                "bad": 3,
            }
        },
        {"pt", "eta", "phi", "mass", "njet"},
    ),
    (
        "skip_if_false_skips",
        [{"kind": "expr", "from": "params.expr", "skip_if_false": "params.on"}],
        {"expr": "pt", "on": False},
        set(),
    ),
    (
        "variation_marker_and_none_skipped",
        [{"kind": "field_list", "from": "params.a.*"}],
        {"a": ["__variation__", None, "pt"]},
        {"pt"},
    ),
]


@pytest.mark.parametrize(
    ("rules", "params", "expected"),
    [case[1:] for case in CASES],
    ids=[case[0] for case in CASES],
)
def test_rule_kind_consumes(
    rules: list[dict[str, Any]], params: dict[str, Any], expected: set[str]
) -> None:
    assert _consumes(rules, params) == expected


@pytest.mark.parametrize(
    ("rules", "params", "error", "message"),
    [
        (
            [{"kind": "nope", "from": "params.x"}],
            {"x": "a"},
            ValueError,
            "Unsupported requires.symbols kind",
        ),
        (
            [{"kind": "expr", "from": "x"}],
            {"x": "a"},
            ValueError,
            "must reference params.*",
        ),
        (
            [{"kind": "expr", "from": "params.x"}],
            {"x": "  "},
            ValueError,
            "must be a non-empty string",
        ),
        (
            [{"kind": "field_list", "from": "params.x"}],
            {"x": 3},
            TypeError,
            "must contain field names",
        ),
        (
            [{"kind": "relative_expr", "from": "params.x"}],
            {"x": "pt"},
            ValueError,
            "requires 'prefix_from'",
        ),
        (
            [
                {
                    "kind": "field_prefix",
                    "from": "params.x",
                    "suffixes": ["a"],
                    "suffixes_from": "params.y",
                }
            ],
            {"x": "a", "y": ["b"]},
            ValueError,
            "cannot set both",
        ),
        (
            [{"kind": "scoped_expr", "from": "params.x", "allowed": ["n"]}],
            {"x": "other > 1"},
            ValueError,
            "Unsupported scoped expression symbol",
        ),
        (
            [{"kind": "expr", "from": "params.x.*"}],
            {"x": "pt"},
            TypeError,
            "requires a list or mapping",
        ),
    ],
    ids=[
        "unknown_kind",
        "from_not_params",
        "blank_expr",
        "field_list_not_names",
        "relative_expr_without_prefix",
        "suffixes_both",
        "scoped_unknown_symbol",
        "wildcard_on_string",
    ],
)
def test_rule_errors(
    rules: list[dict[str, Any]],
    params: dict[str, Any],
    error: type[Exception],
    message: str,
) -> None:
    with pytest.raises(error, match=message):
        _consumes(rules, params)
