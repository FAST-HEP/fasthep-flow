"""Evaluate a workflow expression against event columns.

``eval_expr`` and ``build_expr_scope`` are the v1 evaluator the runtime and the analysis
operations share. They live at the package root, outside the import layers, because both the
compiler (symbol extraction) and the operations in sibling packages use the same operator
spelling (``&&``, ``||``).
"""

from __future__ import annotations

from typing import Any

from hepflow.registry.defaults import default_expr_registry


def replace_logical_operators(expr: str) -> str:
    """Spell ``&&`` and ``||`` as Python's ``and`` and ``or``."""
    return str(expr).replace("&&", " and ").replace("||", " or ")


def build_expr_scope(
    data: Any,
    ctx: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if hasattr(data, "fields"):
        scope = {k: data[k] for k in data.fields}
    elif isinstance(data, dict):
        scope = dict(data)
    else:
        raise TypeError(
            f"Cannot build expression scope from {type(data).__name__}; "
            "expected object with .fields or mapping"
        )

    reg = (ctx or {}).get("expr_registry") or default_expr_registry()
    scope.update(reg.functions)
    scope.update(reg.constants)
    if ctx:
        scope.update(ctx)
    return scope


def eval_expr(
    events: Any,
    expr: str,
    ctx: dict[str, Any] | None = None,
) -> Any:
    """
    v1 expression evaluator:
    - intended for internal prototype use
    - uses eval with restricted builtins
    - variables resolve to event columns

    Pluggable evaluation is expected later: the evaluator is meant to be chosen by the
    expression registry, and ``eval_expr`` the default of it.
    """
    scope = build_expr_scope(events, ctx)
    expr = replace_logical_operators(expr).strip()
    try:
        return eval(expr, {"__builtins__": {}}, scope)
    except NameError as exc:
        symbols = sorted(str(k) for k in scope)
        shown = symbols[:50]
        suffix = " ..." if len(symbols) > 50 else ""
        raise NameError(
            f"{exc}. While evaluating expression {expr!r}. "
            f"Available symbols include: {shown}{suffix}"
        ) from exc
