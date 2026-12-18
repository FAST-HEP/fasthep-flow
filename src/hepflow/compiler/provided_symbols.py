"""The symbols a component spec provides: ``provides.symbols`` rules expanded with the node params.

``provided_symbols_from_spec`` returns the names a node always provides and, separately, those a
``field_list`` rule with ``when_input_has: params.<name>`` provides only when the input stream
holds the field that parameter names. The stream analysis decides the latter, see
:class:`hepflow.model.data_flow.DataDependencyResult`.
"""

from __future__ import annotations

from typing import Any

from hepflow.compiler.param_refs import (
    field_names,
    param_ref,
    rule_should_skip,
    suffixes_for_rule,
    values_from_param_reference,
)
from hepflow.model.component_spec import RuntimeComponentSpec


def provided_symbols_from_spec(
    spec: RuntimeComponentSpec,
    *,
    params: dict[str, Any],
    conditional: dict[str, str],
) -> set[str]:
    """The symbols always provided; names of ``when_input_has`` rules go to ``conditional``."""
    rules = (spec.provides or {}).get("symbols") or []
    if not isinstance(rules, list):
        raise TypeError(f"provides.symbols for {spec.name!r} must be a list")
    symbols: set[str] = set()
    for index, rule in enumerate(rules):
        if not isinstance(rule, dict):
            raise ValueError(
                f"provides.symbols[{index}] for {spec.name!r} must be a mapping"
            )
        found = _rule_symbols(rule, index, spec=spec, params=params)
        condition = rule.get("when_input_has")
        if condition is None:
            symbols.update(found)
            continue
        if rule.get("kind") != "field_list":
            raise ValueError(
                f"when_input_has for {spec.name!r} is only supported on field_list rules"
            )
        reference = param_ref(condition, "when_input_has", spec)
        for needed in values_from_param_reference(params, source=reference, spec=spec):
            if needed:
                conditional.update(dict.fromkeys(found, str(needed)))
    return symbols


def _rule_symbols(
    rule: dict[str, Any],
    index: int,
    *,
    spec: RuntimeComponentSpec,
    params: dict[str, Any],
) -> set[str]:
    kind = rule.get("kind")
    if kind not in {"field_list", "field_prefix", "count", "template"}:
        raise ValueError(
            f"Unsupported provides.symbols kind for {spec.name!r}: {kind!r}"
        )
    if kind == "template":
        return _template_provided_symbols(rule, params=params, spec=spec)
    source = param_ref(rule.get("from"), f"provides.symbols[{index}].from", spec)
    symbols: set[str] = set()
    if rule_should_skip(rule, params=params, spec=spec):
        return symbols
    for value in values_from_param_reference(params, source=source, spec=spec):
        if value is None or value is False:
            continue
        if kind == "field_list":
            symbols.update(field_names(value, source=source, spec_name=spec.name))
        elif kind == "field_prefix":
            suffixes = suffixes_for_rule(rule, params=params, spec=spec)
            symbols.update(
                f"{prefix}_{suffix}"
                for prefix in _provided_prefixes(
                    rule, value, source=source, spec_name=spec.name
                )
                for suffix in suffixes
            )
        elif kind == "count":
            symbols.update(
                f"n{prefix}"
                for prefix in _provided_prefixes(
                    rule, value, source=source, spec_name=spec.name
                )
            )
    return symbols


def _provided_prefixes(
    rule: dict[str, Any],
    value: Any,
    *,
    source: str,
    spec_name: str,
) -> set[str]:
    prefixes = field_names(value, source=source, spec_name=spec_name)
    suffix = rule.get("prefix_suffix")
    if suffix is None:
        return prefixes
    if not isinstance(suffix, str):
        raise ValueError(f"prefix_suffix for {spec_name!r} must be a string")
    return {f"{prefix}{suffix}" for prefix in prefixes}


def _template_provided_symbols(
    rule: dict[str, Any],
    *,
    params: dict[str, Any],
    spec: RuntimeComponentSpec,
) -> set[str]:
    when_true = rule.get("when_true")
    if when_true is not None:
        param_ref(when_true, "template when_true", spec)
        try:
            values = values_from_param_reference(params, source=when_true, spec=spec)
        except TypeError:
            return set()
        if not any(value is True for value in values):
            return set()

    condition = rule.get("unless_false")
    if condition is not None:
        param_ref(condition, "template unless_false", spec)
        if any(
            value is False
            for value in values_from_param_reference(
                params, source=condition, spec=spec
            )
        ):
            return set()

    source = rule.get("from")
    if source is not None:
        param_ref(source, "template from", spec)
        values = values_from_param_reference(params, source=source, spec=spec)
        resolved = {
            str(value).strip()
            for value in values
            if isinstance(value, str) and value.strip()
        }
        if resolved:
            return resolved
        if any(value is False or value is None for value in values):
            return set()

    template = rule.get("template")
    if not isinstance(template, str) or not template.strip():
        raise ValueError(f"template rule for {spec.name!r} requires a string template")
    return {_format_param_template(template, params=params, spec=spec)}


def _format_param_template(
    template: str,
    *,
    params: dict[str, Any],
    spec: RuntimeComponentSpec,
) -> str:
    values: dict[str, str] = {}
    for raw in template.split("{")[1:]:
        token = raw.split("}", 1)[0]
        param_ref(token, f"Template token {token!r}", spec)
        resolved = values_from_param_reference(params, source=token, spec=spec)
        names = [
            str(value).strip()
            for value in resolved
            if isinstance(value, str) and value.strip()
        ]
        if len(names) != 1:
            raise ValueError(
                f"Template token {token!r} for {spec.name!r} must resolve to one string"
            )
        values[token] = names[0]
    out = template
    for token, value in values.items():
        out = out.replace("{" + token + "}", value)
    return out
