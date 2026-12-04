from __future__ import annotations

from types import SimpleNamespace

import pytest

from hepflow.expr import build_expr_scope, eval_expr, replace_logical_operators


def test_eval_expr_reads_columns_and_logical_operator_spellings() -> None:
    events = {"pt": 30, "eta": 1}

    assert eval_expr(events, "pt > 20 && eta < 2") is True
    assert eval_expr(events, " pt > 40 || eta > 2 ") is False


def test_eval_expr_sees_registry_functions_constants_and_context() -> None:
    registry = SimpleNamespace(
        functions={"double": lambda x: 2 * x}, constants={"k": 3}
    )
    ctx = {"expr_registry": registry, "extra": 5}

    assert eval_expr({"x": 4}, "double(x) + k + extra", ctx) == 16


def test_context_overrides_columns_in_the_scope() -> None:
    assert build_expr_scope({"x": 1}, {"x": 2})["x"] == 2


def test_unknown_symbol_names_the_expression_and_available_symbols() -> None:
    with pytest.raises(NameError, match=r"expression 'y \+ 1'.*Available symbols.*'x'"):
        eval_expr({"x": 1}, "y + 1")


def test_scope_needs_fields_or_mapping() -> None:
    with pytest.raises(TypeError, match="Cannot build expression scope from int"):
        build_expr_scope(3)


def test_replace_logical_operators() -> None:
    assert replace_logical_operators("a && b || c") == "a  and  b  or  c"
