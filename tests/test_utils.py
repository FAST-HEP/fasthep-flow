from __future__ import annotations

import json
import stat
from pathlib import Path

import pytest

from hepflow.utils import (
    accepts_keyword,
    atomic_write_bytes,
    drop_none,
    filter_keywords,
    write_json_atomic,
)


def test_atomic_write_replaces_and_leaves_no_temporary_file(tmp_path: Path) -> None:
    target = tmp_path / "sub" / "out.bin"

    assert atomic_write_bytes(target, b"one") is True
    assert atomic_write_bytes(target, b"two") is True

    assert target.read_bytes() == b"two"
    assert [p.name for p in target.parent.iterdir()] == ["out.bin"]


def test_atomic_write_without_replace_never_overwrites(tmp_path: Path) -> None:
    target = tmp_path / "out.bin"

    assert atomic_write_bytes(target, b"first", replace=False) is True
    assert atomic_write_bytes(target, b"second", replace=False) is False

    assert target.read_bytes() == b"first"
    assert [p.name for p in tmp_path.iterdir()] == ["out.bin"]


def test_atomic_write_failure_removes_the_temporary_file(tmp_path: Path) -> None:
    target = tmp_path / "taken"
    target.mkdir()

    with pytest.raises(IsADirectoryError):
        atomic_write_bytes(target, b"data")

    assert [p.name for p in tmp_path.iterdir()] == ["taken"]


def test_atomic_write_mode_follows_the_umask_not_mkstemp(tmp_path: Path) -> None:
    target = tmp_path / "out.bin"
    atomic_write_bytes(target, b"x")

    assert stat.S_IMODE(target.stat().st_mode) != 0o600


def test_write_json_atomic_is_indented_with_a_trailing_newline(tmp_path: Path) -> None:
    target = tmp_path / "out.json"

    write_json_atomic({"b": 1, "a": [2]}, target, sort_keys=True)

    text = target.read_text(encoding="utf-8")
    assert text.endswith("}\n")
    assert list(json.loads(text)) == ["a", "b"]
    assert text.startswith('{\n  "a"')


def test_drop_none_keeps_falsy_values() -> None:
    assert drop_none({"a": None, "b": 0, "c": "", "d": False}) == {
        "b": 0,
        "c": "",
        "d": False,
    }


def _named(a: int, *, b: int = 0) -> None: ...


def _variadic(**kwargs: object) -> None: ...


def _positional_only(a: int, /) -> None: ...


def test_accepts_keyword_by_name_or_var_keyword() -> None:
    assert accepts_keyword(_named, "a")
    assert accepts_keyword(_named, "b")
    assert not accepts_keyword(_named, "c")
    assert accepts_keyword(_variadic, "anything")
    assert not accepts_keyword(_positional_only, "a")


def test_accepts_keyword_is_false_when_the_signature_is_unreadable() -> None:
    assert not accepts_keyword(object(), "a")


def test_filter_keywords_drops_what_the_callee_does_not_take() -> None:
    kwargs = {"a": 1, "b": 2, "c": 3}

    assert filter_keywords(_named, kwargs) == {"a": 1, "b": 2}
    assert filter_keywords(_variadic, kwargs) == kwargs
    assert filter_keywords(_positional_only, kwargs) == {}
