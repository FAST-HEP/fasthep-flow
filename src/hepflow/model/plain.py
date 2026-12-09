"""Plain JSON/YAML data from a record: the one place that turns a dataclass into a dict."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from typing import Any


def to_plain(value: Any) -> Any:
    """``value`` as dicts, lists and scalars.

    A dataclass becomes a dict of its fields in declaration order, leaving out the fields
    that are ``None``; a tuple or list becomes a list and a mapping a dict, each element
    converted the same way. Everything else is returned as it is.
    """
    if is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: to_plain(item)
            for field in fields(value)
            if (item := getattr(value, field.name)) is not None
        }
    if isinstance(value, Mapping):
        return {key: to_plain(item) for key, item in value.items()}
    if isinstance(value, tuple | list):
        return [to_plain(item) for item in value]
    return value
