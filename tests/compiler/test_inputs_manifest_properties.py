from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml
from hypothesis import given
from hypothesis import strategies as st
from tests.strategies import input_rows

from hepflow.compiler.inputs_manifest import InputCollector, write_inputs_manifest


def _manifest(directory: Path, rows: list[dict[str, Any]]) -> dict[str, Any]:
    path = write_inputs_manifest(directory, root="/r", inputs=rows)
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@given(rows=input_rows(), data=st.data())
def test_rows_and_bundle_id_do_not_depend_on_input_order(
    tmp_path_factory: Any, rows: list[dict[str, Any]], data: st.DataObject
) -> None:
    shuffled = data.draw(st.permutations(rows))

    one = _manifest(tmp_path_factory.mktemp("a"), rows)
    other = _manifest(tmp_path_factory.mktemp("b"), list(shuffled))

    assert one["inputs"] == other["inputs"]
    assert one["bundle_id"] == other["bundle_id"]


@given(rows=input_rows())
def test_a_repeated_row_collapses(rows: list[dict[str, Any]]) -> None:
    collector = InputCollector.from_rows([*rows, *rows])

    assert collector.rows() == InputCollector.from_rows(rows).rows()


@given(rows=input_rows().filter(bool), data=st.data())
def test_changing_an_input_changes_the_bundle_id(
    tmp_path_factory: Any, rows: list[dict[str, Any]], data: st.DataObject
) -> None:
    index = data.draw(st.integers(0, len(rows) - 1))
    changed = [dict(row) for row in rows]
    changed[index]["sha256"] = rows[index]["sha256"] + "0"

    one = _manifest(tmp_path_factory.mktemp("a"), rows)
    other = _manifest(tmp_path_factory.mktemp("b"), changed)

    assert one["bundle_id"] != other["bundle_id"]
