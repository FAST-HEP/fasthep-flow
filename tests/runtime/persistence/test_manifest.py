from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from hepflow.model.persistence import StorageBinding, StorageCall
from hepflow.model.product_manifest import PayloadRef, ProductEntry
from hepflow.runtime.persistence.errors import (
    InvalidBinding,
    ManifestNotPublished,
    MissingEvidence,
    MissingPayload,
    SizeOrHashMismatch,
)
from hepflow.runtime.persistence.manifest import (
    describe_payload,
    parse_manifest,
    read_manifest,
    write_product_set,
)


def _product_entry(folder: Path, text: str = '{"a": 1}') -> ProductEntry:
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "counts.json").write_text(text, encoding="utf-8")
    return ProductEntry(
        producer_node="stage.Fill",
        output_name="counts",
        product_kind="toy_counts",
        scope="dataset",
        dataset_name="Zmumu",
        storage=StorageBinding(
            capability="toy.counts",
            capability_version="1",
            container="json",
            save=StorageCall("pkg:save", "0.1"),
            load=StorageCall("pkg:load", "0.1"),
        ),
        payloads=(describe_payload(folder, "counts.json", role="data"),),
    )


def test_manifest_round_trips_and_validates(tmp_path: Path) -> None:
    entry = _product_entry(tmp_path / "set")
    path = write_product_set(
        tmp_path / "set", [entry], {"records": []}, plan_hash="sha256:abc"
    )

    manifest = read_manifest(path)

    assert path.name == "manifest.json"
    assert manifest.schema_version == "2"
    assert manifest.plan_hash == "sha256:abc"
    assert manifest.products == (entry,)
    assert manifest.evidence == "evidence.json"


def test_manifest_written_last_and_atomically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "set"
    entry = _product_entry(folder)
    seen: dict[str, bool] = {}
    real_replace = Path.replace

    def spy(self: Path, target: Path) -> Path:
        seen["evidence_first"] = (folder / "evidence.json").exists()
        seen["final_absent"] = not (folder / "manifest.json").exists()
        seen["same_dir"] = self.parent == Path(target).parent
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", spy)
    write_product_set(folder, [entry], {}, plan_hash="h")

    assert seen == {"evidence_first": True, "final_absent": True, "same_dir": True}


def test_crash_before_rename_leaves_nothing_published(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "set"
    entry = _product_entry(folder)

    def boom(self: Path, target: Path) -> Path:
        raise OSError("disk full")

    monkeypatch.setattr(Path, "replace", boom)
    with pytest.raises(OSError, match="disk full"):
        write_product_set(folder, [entry], {}, plan_hash="h")

    assert not (folder / "manifest.json").exists()
    with pytest.raises(ManifestNotPublished):
        read_manifest(folder / "manifest.json")


def test_missing_manifest_means_unpublished(tmp_path: Path) -> None:
    folder = tmp_path / "set"
    _product_entry(folder)
    (folder / "evidence.json").write_text("{}", encoding="utf-8")

    with pytest.raises(ManifestNotPublished):
        read_manifest(folder / "manifest.json")


def test_missing_payload_names_producer_output_kind(tmp_path: Path) -> None:
    folder = tmp_path / "set"
    path = write_product_set(folder, [_product_entry(folder)], {}, plan_hash="h")
    (folder / "counts.json").unlink()

    with pytest.raises(MissingPayload) as caught:
        read_manifest(path)

    assert caught.value.code == "missing_payload"
    assert (
        caught.value.producer_node,
        caught.value.output_name,
        caught.value.kind,
    ) == ("stage.Fill", "counts", "toy_counts")


def test_same_size_edit_caught_by_sha256(tmp_path: Path) -> None:
    folder = tmp_path / "set"
    path = write_product_set(
        folder, [_product_entry(folder, '{"a": 1}')], {}, plan_hash="h"
    )
    (folder / "counts.json").write_text('{"a": 2}', encoding="utf-8")

    with pytest.raises(SizeOrHashMismatch, match="sha256"):
        read_manifest(path)


def test_size_mismatch(tmp_path: Path) -> None:
    folder = tmp_path / "set"
    path = write_product_set(folder, [_product_entry(folder)], {}, plan_hash="h")
    (folder / "counts.json").write_text('{"a": 1, "b": 2}', encoding="utf-8")

    with pytest.raises(SizeOrHashMismatch, match="size"):
        read_manifest(path)


def test_missing_evidence(tmp_path: Path) -> None:
    folder = tmp_path / "set"
    path = write_product_set(folder, [_product_entry(folder)], {}, plan_hash="h")
    (folder / "evidence.json").unlink()

    with pytest.raises(MissingEvidence):
        read_manifest(path)


def test_evidence_without_manifest_is_ignored_on_restore(tmp_path: Path) -> None:
    folder = tmp_path / "set"
    _product_entry(folder)
    (folder / "evidence.json").write_text(json.dumps({"x": 1}), encoding="utf-8")

    with pytest.raises(ManifestNotPublished):
        read_manifest(folder / "manifest.json")


def test_payload_ref_is_plain_data() -> None:
    ref = PayloadRef(uri="a.json", size_bytes=2, sha256="00", role=None)
    assert PayloadRef.from_dict(ref.to_dict()) == ref


def _manifest_data(tmp_path: Path) -> dict[str, Any]:
    folder = tmp_path / "set"
    path = write_product_set(folder, [_product_entry(folder)], {}, plan_hash="h")
    data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    return data


def test_manifest_file_lists_schema_version_last(tmp_path: Path) -> None:
    assert list(_manifest_data(tmp_path))[-1] == "schema_version"


def test_unset_optional_fields_are_left_out_of_the_file(tmp_path: Path) -> None:
    data = _manifest_data(tmp_path)
    product = data["products"][0]

    assert "variant" not in product["storage"]
    assert "locator" not in product["storage"]
    assert product["dataset_name"] == "Zmumu"
    assert product["payloads"][0]["role"] == "data"

    del product["dataset_name"]
    del product["payloads"][0]["role"]
    parsed = parse_manifest(data).products[0]
    assert (parsed.dataset_name, parsed.payloads[0].role) == (None, None)


def test_manifest_of_another_schema_version_is_refused_before_its_content(
    tmp_path: Path,
) -> None:
    data = _manifest_data(tmp_path)
    data["schema_version"] = "1"
    data["products"] = [{"producer_node": "stage.Fill", "legacy": True}]

    with pytest.raises(InvalidBinding, match="schema_version '1' is not '2'") as caught:
        parse_manifest(data)

    assert caught.value.producer_node == "stage.Fill"


def test_manifest_without_schema_version_is_refused(tmp_path: Path) -> None:
    data = _manifest_data(tmp_path)
    del data["schema_version"]

    with pytest.raises(InvalidBinding, match="schema_version None"):
        parse_manifest(data)


def test_size_bytes_is_not_coerced_and_the_error_names_the_field(
    tmp_path: Path,
) -> None:
    data = _manifest_data(tmp_path)
    data["products"][0]["payloads"][0]["size_bytes"] = "8"

    with pytest.raises(
        InvalidBinding, match=r"products\[0\]\.payloads\[0\]\.size_bytes"
    ) as caught:
        parse_manifest(data)

    assert (caught.value.producer_node, caught.value.output_name) == (
        "stage.Fill",
        "counts",
    )


def test_missing_required_field_is_an_invalid_binding(tmp_path: Path) -> None:
    data = _manifest_data(tmp_path)
    del data["products"][0]["storage"]["save"]

    with pytest.raises(InvalidBinding, match="save"):
        parse_manifest(data)


def test_blank_binding_text_is_an_invalid_binding(tmp_path: Path) -> None:
    data = _manifest_data(tmp_path)
    data["products"][0]["storage"]["capability"] = " "

    with pytest.raises(InvalidBinding, match="capability is required"):
        parse_manifest(data)
