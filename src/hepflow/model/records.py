"""The base of the persisted records: a frozen msgspec struct with a plain form.

``to_dict`` leaves out the fields a subclass with ``omit_defaults=True`` still has at their
default; ``from_dict`` checks types and raises ``msgspec.ValidationError`` with the path
of the field that is wrong.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Self

import msgspec


class Record(msgspec.Struct, frozen=True):
    def to_dict(self) -> dict[str, Any]:
        return msgspec.to_builtins(self)  # type: ignore[no-any-return]

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> Self:
        return msgspec.convert(data, cls)
