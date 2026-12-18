"""Reading parameter references of a component spec rule: ``params.x`` values and field names."""

from __future__ import annotations

from typing import Any

from hepflow.model.component_spec import RuntimeComponentSpec


def param_ref(value: Any, what: str, spec: RuntimeComponentSpec) -> str:
    """Return ``value`` if it is a ``params.*`` reference, else raise naming ``what``."""
    if not isinstance(value, str) or not value.startswith("params."):
        raise ValueError(f"{what} for {spec.name!r} must reference params.*")
    return value


def values_from_param_reference(
    params: dict[str, Any],
    *,
    source: str,
    spec: RuntimeComponentSpec,
) -> list[Any]:
    values: list[Any] = [params]
    source_parts = source.split(".")
    root_param = source_parts[1] if len(source_parts) > 1 else None
    for depth, segment in enumerate(source_parts[1:]):
        next_values: list[Any] = []
        for value in values:
            if value is None:
                continue
            if segment == "*":
                if isinstance(value, list):
                    next_values.extend(value)
                    continue
                if isinstance(value, dict):
                    next_values.extend(value.values())
                    continue
                schema = spec.params.get(root_param) if root_param else None
                if isinstance(schema, dict) and schema.get("hooks"):
                    continue
                raise TypeError(
                    f"Wildcard in {source} for {spec.name!r} requires a list or mapping"
                )
            if not isinstance(value, dict):
                raise TypeError(
                    f"Cannot resolve {source} for {spec.name!r}: "
                    f"{segment!r} is not inside a mapping"
                )
            if segment in value:
                next_values.append(value[segment])
            elif depth == 0:
                schema = spec.params.get(segment)
                if isinstance(schema, dict) and "default" in schema:
                    next_values.append(schema["default"])
        values = next_values
    return values


def suffixes_for_rule(
    rule: dict[str, Any],
    *,
    params: dict[str, Any],
    spec: RuntimeComponentSpec,
) -> set[str]:
    suffixes = rule.get("suffixes")
    suffixes_from = rule.get("suffixes_from")
    if suffixes is not None and suffixes_from is not None:
        raise ValueError(
            f"field_prefix rule for {spec.name!r} cannot set both "
            "'suffixes' and 'suffixes_from'"
        )
    if suffixes_from is not None:
        param_ref(suffixes_from, "field_prefix suffixes_from", spec)
        resolved = param_field_names(
            params,
            source=suffixes_from,
            spec=spec,
            param_name="suffixes_from",
            optional=bool(rule.get("optional")),
        )
    else:
        if not isinstance(suffixes, list) or not all(
            isinstance(item, str) and item for item in suffixes
        ):
            raise ValueError(
                f"field_prefix rule for {spec.name!r} requires string suffixes"
            )
        resolved = {item.strip() for item in suffixes}
    exclude_from = rule.get("exclude_suffixes_from")
    if exclude_from is not None:
        param_ref(exclude_from, "field_prefix exclude_suffixes_from", spec)
        resolved -= param_field_names(
            params,
            source=exclude_from,
            spec=spec,
            param_name="exclude_suffixes_from",
            optional=True,
        )
    return resolved


def param_field_names(
    params: dict[str, Any],
    *,
    source: str,
    spec: RuntimeComponentSpec,
    param_name: str,
    optional: bool = False,
) -> set[str]:
    fields: set[str] = set()
    for value in values_from_param_reference(params, source=source, spec=spec):
        if value is None or value is False:
            continue
        fields.update(field_names(value, source=source, spec_name=spec.name))
    if not fields and not optional:
        raise ValueError(
            f"{param_name}={source!r} for {spec.name!r} did not resolve to fields"
        )
    return fields


def rule_should_skip(
    rule: dict[str, Any],
    *,
    params: dict[str, Any],
    spec: RuntimeComponentSpec,
) -> bool:
    skip_if_false = rule.get("skip_if_false")
    if skip_if_false is None:
        return False
    param_ref(skip_if_false, "skip_if_false", spec)
    return any(
        value is False
        for value in values_from_param_reference(
            params,
            source=skip_if_false,
            spec=spec,
        )
    )


def field_names(value: Any, *, source: str, spec_name: str) -> set[str]:
    if isinstance(value, str):
        values = [value]
    elif isinstance(value, list):
        values = value
    elif isinstance(value, dict):
        values = list(value)
    else:
        raise TypeError(f"{source} for {spec_name!r} must contain field names")
    if not all(isinstance(item, str) and item.strip() for item in values):
        raise ValueError(f"{source} for {spec_name!r} contains an invalid field name")
    return {item.strip() for item in values}
