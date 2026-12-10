from __future__ import annotations

import json
import tempfile
from pathlib import Path

from hypothesis import given
from hypothesis import strategies as st
from tests.builders import execution_node

from hepflow.build_layout import BuildPaths
from hepflow.runtime.materialize import materialize_product


def _write_text(text: str):
    def write(path: Path) -> None:
        path.write_text(text, encoding="utf-8")

    return write


def _materialize(tmp_path: Path, stage: str, text: str = "x", **kwargs):
    return materialize_product(
        execution_node(
            f"stage.{stage}",
            role="transform",
            impl="toy.product",
            meta={"stage_id": stage},
        ),
        outdir=tmp_path,
        build_paths=kwargs.pop("build_paths", None),
        family="things",
        suffix="json",
        write=_write_text(text),
    )


def test_writes_the_artifact_and_lists_it_in_the_family_manifest(
    tmp_path: Path,
) -> None:
    item = _materialize(tmp_path, "A", "payload")

    assert item == {
        "id": "A",
        "path": "artifacts/things/A.json",
        "producer": "stage.A",
    }
    assert (tmp_path / item["path"]).read_text(encoding="utf-8") == "payload"
    manifest = (tmp_path / "artifacts/things/manifest.json").read_text(encoding="utf-8")
    assert manifest == json.dumps({"things": [item]}, indent=2, sort_keys=True) + "\n"


def test_a_second_product_is_added_in_id_order_and_a_repeat_replaces(
    tmp_path: Path,
) -> None:
    _materialize(tmp_path, "B")
    _materialize(tmp_path, "A")
    _materialize(tmp_path, "B", "again")

    manifest = json.loads(
        (tmp_path / "artifacts/things/manifest.json").read_text("utf-8")
    )
    assert [entry["id"] for entry in manifest["things"]] == ["A", "B"]


def test_other_keys_of_an_existing_manifest_are_kept(tmp_path: Path) -> None:
    path = tmp_path / "artifacts/things/manifest.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"things": ["junk"], "note": "kept"}), encoding="utf-8")

    _materialize(tmp_path, "A")

    manifest = json.loads(path.read_text("utf-8"))
    assert manifest["note"] == "kept"
    assert [entry["id"] for entry in manifest["things"]] == ["A"]


def test_build_paths_place_the_artifact_below_the_variation(tmp_path: Path) -> None:
    paths = BuildPaths(root=tmp_path, variation="up")

    item = _materialize(tmp_path, "A", build_paths=paths)

    assert item["path"] == "artifacts/up/things/A.json"
    assert (tmp_path / "artifacts/up/things/manifest.json").is_file()


@given(st.lists(st.sampled_from("ABCDE"), min_size=1, max_size=12))
def test_the_manifest_lists_each_id_once_in_order(ids: list[str]) -> None:
    with tempfile.TemporaryDirectory() as raw:
        root = Path(raw)
        for stage in ids:
            _materialize(root, stage)
        manifest = json.loads(
            (root / "artifacts/things/manifest.json").read_text("utf-8")
        )

    assert [entry["id"] for entry in manifest["things"]] == sorted(set(ids))
