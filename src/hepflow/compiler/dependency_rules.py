"""Which data symbols a component consumes and provides, read from its spec.

``parse_component_data_dependencies`` turns the ``data_dependencies`` rules of a component spec
(and its custom parser, if any) into the symbols the node requires and provides. The stream
analysis in :mod:`hepflow.compiler.stream_flow` uses the result; it does not read specs itself.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from hepflow.compiler.expr_symbols import data_symbols_in_expr
from hepflow.compiler.param_refs import (
    field_names,
    param_field_names,
    param_ref,
    rule_should_skip,
    suffixes_for_rule,
    values_from_param_reference,
)
from hepflow.compiler.provided_symbols import provided_symbols_from_spec
from hepflow.model.component_spec import RuntimeComponentSpec
from hepflow.model.data_flow import DataDependencyResult, DependencyContext
from hepflow.registry.loaders import load_object


def parse_component_data_dependencies(
    *,
    spec: Any,
    params: dict[str, Any],
    dep_ctx: DependencyContext,
) -> DataDependencyResult:
    component_spec = RuntimeComponentSpec.from_obj(spec)
    result = DataDependencyResult()
    declared_provides = provided_symbols_from_spec(
        component_spec,
        params=params,
        conditional=result.produces_if_input,
    )
    result.produces.update(declared_provides)
    result.consumes.update(
        _required_symbols_from_spec(
            component_spec,
            params=params,
            dep_ctx=dep_ctx,
            produced=declared_provides,
        )
    )
    return _merge_custom_dependency_parser(
        result,
        spec=component_spec,
        params=params,
        dep_ctx=dep_ctx,
    )


def _merge_custom_dependency_parser(
    result: DataDependencyResult,
    *,
    spec: RuntimeComponentSpec,
    params: dict[str, Any],
    dep_ctx: DependencyContext,
) -> DataDependencyResult:
    parser_ref = spec.dependency_parser
    if parser_ref is None:
        return result

    parser = load_object(parser_ref) if isinstance(parser_ref, str) else parser_ref
    if not callable(parser):
        raise TypeError(f"dependency_parser for {spec.name!r} must be callable")

    parsed = parser(
        params,
        known_functions=dep_ctx.known_functions,
        known_constants=dep_ctx.known_constants,
        context_symbols=dep_ctx.context_symbols,
    )
    if not isinstance(parsed, DataDependencyResult):
        raise TypeError(
            f"dependency_parser for {spec.name!r} must return DataDependencyResult"
        )

    result.consumes.update(parsed.consumes)
    result.produces.update(parsed.produces)
    return result


@dataclass(frozen=True)
class _RuleUse:
    """One ``requires.symbols`` rule with what its handler needs to read it."""

    rule: dict[str, Any]
    source: str
    params: dict[str, Any]
    spec: RuntimeComponentSpec
    dep_ctx: DependencyContext
    produced: set[str]


def _symbols_in(
    expression: str, dep_ctx: DependencyContext, produced: set[str]
) -> set[str]:
    return data_symbols_in_expr(
        expression,
        known_functions=dep_ctx.known_functions,
        known_constants=dep_ctx.known_constants,
        context_symbols=dep_ctx.context_symbols,
        produced=produced,
    )


def _field_list_symbols(value: Any, use: _RuleUse) -> set[str]:
    return field_names(value, source=use.source, spec_name=use.spec.name)


def _field_prefix_symbols(value: Any, use: _RuleUse) -> set[str]:
    suffixes = suffixes_for_rule(use.rule, params=use.params, spec=use.spec)
    return {
        f"{prefix}_{suffix}"
        for prefix in field_names(value, source=use.source, spec_name=use.spec.name)
        for suffix in suffixes
    }


def _relative_expr_symbols(value: Any, use: _RuleUse) -> set[str]:
    prefix_source = use.rule.get("prefix_from")
    if not isinstance(prefix_source, str) or not prefix_source.startswith("params."):
        raise ValueError(
            f"relative_expr rule for {use.spec.name!r} requires "
            "'prefix_from' referencing params.*"
        )
    prefixes = param_field_names(
        use.params,
        source=prefix_source,
        spec=use.spec,
        param_name="prefix_from",
    )
    symbols: set[str] = set()
    for expression in _expression_values(value, source=use.source, spec=use.spec):
        fields = _symbols_in(expression, use.dep_ctx, use.produced)
        symbols.update(f"{prefix}_{field}" for prefix in prefixes for field in fields)
    return symbols


def _scoped_expr_symbols(value: Any, use: _RuleUse) -> set[str]:
    symbols: set[str] = set()
    for expression in _expression_values(value, source=use.source, spec=use.spec):
        symbols.update(
            _scoped_expression_dependencies(
                expression,
                rule=use.rule,
                params=use.params,
                spec=use.spec,
                dep_ctx=use.dep_ctx,
            )
        )
    return symbols


def _cutflow_symbols(value: Any, use: _RuleUse) -> set[str]:
    symbols: set[str] = set()
    for expression in _cutflow_expressions(value):
        symbols.update(_symbols_in(expression, use.dep_ctx, use.produced))
    return symbols


def _expr_symbols(value: Any, use: _RuleUse) -> set[str]:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(
            f"{use.source} for {use.spec.name!r} must be a non-empty string "
            f"for kind {use.rule.get('kind')!r}"
        )
    return _symbols_in(value, use.dep_ctx, use.produced)


#: One handler per ``requires.symbols`` rule kind: the symbols one parameter value requires.
_RULE_HANDLERS: dict[str, Callable[[Any, _RuleUse], set[str]]] = {
    "cutflow": _cutflow_symbols,
    "expr": _expr_symbols,
    "expr_or_field": _expr_symbols,
    "field_list": _field_list_symbols,
    "field_prefix": _field_prefix_symbols,
    "relative_expr": _relative_expr_symbols,
    "scoped_expr": _scoped_expr_symbols,
}


def _required_symbols_from_spec(
    spec: RuntimeComponentSpec,
    *,
    params: dict[str, Any],
    dep_ctx: DependencyContext,
    produced: set[str],
) -> set[str]:
    rules = (spec.requires or {}).get("symbols") or []
    if not isinstance(rules, list):
        raise TypeError(f"requires.symbols for {spec.name!r} must be a list")

    symbols: set[str] = set()
    for index, rule in enumerate(rules):
        if not isinstance(rule, dict):
            raise TypeError(
                f"requires.symbols[{index}] for {spec.name!r} must be a mapping"
            )
        kind = rule.get("kind")
        handler = _RULE_HANDLERS.get(kind) if isinstance(kind, str) else None
        if handler is None:
            raise ValueError(
                f"Unsupported requires.symbols kind for {spec.name!r}: {kind!r}"
            )
        source = param_ref(rule.get("from"), f"requires.symbols[{index}].from", spec)
        if rule_should_skip(rule, params=params, spec=spec):
            continue
        use = _RuleUse(rule, source, params, spec, dep_ctx, produced)
        for value in values_from_param_reference(params, source=source, spec=spec):
            if value is None or value == "__variation__":
                continue
            symbols.update(handler(value, use))
    return symbols


def _expression_values(
    value: Any,
    *,
    source: str,
    spec: RuntimeComponentSpec,
) -> list[str]:
    if value is None or value is False:
        return []
    if isinstance(value, str):
        values = [value]
    elif isinstance(value, list):
        values = value
    else:
        raise TypeError(f"{source} for {spec.name!r} must contain expression strings")
    expressions: list[str] = []
    for item in values:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                f"{source} for {spec.name!r} contains an invalid expression"
            )
        expressions.append(item.strip())
    return expressions


def _scoped_expression_dependencies(
    expression: str,
    *,
    rule: dict[str, Any],
    params: dict[str, Any],
    spec: RuntimeComponentSpec,
    dep_ctx: DependencyContext,
) -> set[str]:
    symbols = _symbols_in(expression, dep_ctx, set())
    allowed = {str(item) for item in list(rule.get("allowed") or [])}
    runtime_symbols = {str(item) for item in list(rule.get("runtime_symbols") or [])}
    symbol_prefixes = [str(item) for item in list(rule.get("symbol_prefixes") or [])]
    dependency = rule.get("dependency", "prefixes")

    dependencies: set[str] = set()
    for symbol in sorted(symbols):
        if symbol in runtime_symbols:
            continue
        if symbol in allowed:
            if dependency not in {"none", None}:
                raise ValueError(
                    f"scoped_expr symbol {symbol!r} for {spec.name!r} has no "
                    "declared dependency mapping"
                )
            continue
        matched_prefix = next(
            (prefix for prefix in symbol_prefixes if symbol.startswith(prefix)),
            None,
        )
        if matched_prefix is None:
            expected = sorted(
                [*allowed, *(f"{item}<field>" for item in symbol_prefixes)]
            )
            raise ValueError(
                f"Unsupported scoped expression symbol {symbol!r} for {spec.name!r}; "
                f"expected one of {expected}"
            )
        field = symbol.removeprefix(matched_prefix)
        if not field:
            raise ValueError(
                f"Scoped expression symbol {symbol!r} for {spec.name!r} "
                "does not include a field suffix"
            )
        prefixes_from = rule.get("prefixes_from")
        if not isinstance(prefixes_from, str) or not prefixes_from.startswith(
            "params."
        ):
            raise ValueError(
                f"scoped_expr rule for {spec.name!r} requires "
                "'prefixes_from' referencing params.*"
            )
        prefixes = param_field_names(
            params,
            source=prefixes_from,
            spec=spec,
            param_name="prefixes_from",
        )
        dependencies.update(f"{prefix}_{field}" for prefix in prefixes)
    return dependencies


def _cutflow_expressions(selection: Any) -> list[str]:
    if not isinstance(selection, dict):
        return []
    expressions: list[str] = []
    for raw_group in selection.values():
        if isinstance(raw_group, list):
            raw_steps: Any = raw_group
        elif isinstance(raw_group, dict):
            raw_steps = raw_group.get("steps", raw_group.get("cuts", []))
        else:
            continue
        if not isinstance(raw_steps, list):
            continue
        for step in raw_steps:
            if isinstance(step, str) and step.strip():
                expressions.append(step)
            elif isinstance(step, dict):
                expression = step.get("expr")
                if isinstance(expression, str) and expression.strip():
                    expressions.append(expression)
                reduce_spec = step.get("reduce")
                if isinstance(reduce_spec, dict):
                    over = reduce_spec.get("over")
                    if isinstance(over, str) and over.strip():
                        expressions.append(over)
    return expressions
