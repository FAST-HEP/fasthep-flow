from __future__ import annotations

from dataclasses import dataclass
from types import MappingProxyType

from hepflow.model.plain import to_plain


@dataclass(frozen=True)
class _Inner:
    name: str
    note: str | None = None


@dataclass(frozen=True)
class _Outer:
    inner: _Inner
    items: tuple[_Inner, ...]
    extra: object = None


def test_a_dataclass_becomes_a_dict_without_its_none_fields() -> None:
    value = _Outer(
        inner=_Inner("a"),
        items=(_Inner("b", "kept"),),
        extra=MappingProxyType({"k": 1}),
    )

    assert to_plain(value) == {
        "inner": {"name": "a"},
        "items": [{"name": "b", "note": "kept"}],
        "extra": {"k": 1},
    }
    assert list(to_plain(value)) == ["inner", "items", "extra"]


def test_scalars_and_a_class_are_returned_as_they_are() -> None:
    assert to_plain(3) == 3
    assert to_plain(None) is None
    assert to_plain(_Inner) is _Inner
