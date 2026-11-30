"""The `module:object` reference format shared by registries, profiles and hook specs."""

from __future__ import annotations

from typing import Any


def is_object_ref(value: Any) -> bool:
    """True when `value` has the `module:object` shape (not whether it imports)."""
    return isinstance(value, str) and ":" in value
