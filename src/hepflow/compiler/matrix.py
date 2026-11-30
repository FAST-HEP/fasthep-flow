"""Matrix expansion shared by the systematics normaliser and ``flow.expand_mapping_matrix``.

A matrix names axes with their values; every combination fills the ``{axis}`` references of a
template. Both users validate their own axes; this module walks the combinations and the templates.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from copy import deepcopy
from itertools import product
from string import Formatter
from typing import Any


def matrix_combinations(
    axes: Sequence[tuple[str, Sequence[Any]]],
) -> Iterator[dict[str, Any]]:
    """Every combination of the axis values, the last axis varying fastest."""
    names = [name for name, _values in axes]
    for combination in product(*(values for _name, values in axes)):
        yield dict(zip(names, combination, strict=True))


def substitute_templates(
    value: Any,
    values: dict[str, Any],
    where: str,
    *,
    keep_objects: bool = False,
) -> Any:
    """Fill the ``{axis}`` references in every string of ``value``, keys included.

    With ``keep_objects`` a string that is exactly ``{axis}`` becomes the axis value itself, not its
    text. ``where`` prefixes the error for a malformed reference.
    """
    if isinstance(value, str):
        return _format_string(value, values, where, keep_objects)
    if isinstance(value, list):
        return [
            substitute_templates(item, values, where, keep_objects=keep_objects)
            for item in value
        ]
    if isinstance(value, dict):
        return {
            substitute_templates(
                key, values, where, keep_objects=keep_objects
            ): substitute_templates(item, values, where, keep_objects=keep_objects)
            for key, item in value.items()
        }
    return deepcopy(value)


def _format_string(
    value: str, values: dict[str, Any], where: str, keep_objects: bool
) -> Any:
    for _literal, field_name, format_spec, conversion in Formatter().parse(value):
        if field_name is None:
            continue
        if not field_name.isidentifier():
            raise ValueError(
                f"{where} template reference {field_name!r} must be a matrix axis name"
            )
        if field_name not in values:
            raise ValueError(
                f"{where} template references unknown matrix axis {field_name!r}"
            )
        if format_spec or conversion is not None:
            raise ValueError(
                f"{where} template reference {field_name!r} must not use format specs"
            )
    if keep_objects:
        for axis, axis_value in values.items():
            if value == "{" + axis + "}":
                return deepcopy(axis_value)
    return value.format(**values)
