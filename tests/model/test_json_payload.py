from __future__ import annotations

import json
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st
from tests.toy_components.persistence import (
    publish_toy_set,
    registry_with,
    toy_capability,
)

from hepflow.api import restore_products
from hepflow.model.persistence import (
    PAYLOAD_FORMAT_VERSION,
    load_json_payload,
    save_json_payload,
)

IDENTITY = {
    "producer_node": "stage.Fill",
    "output_name": "pt",
    "product_kind": "histogram",
    "dataset_name": "Zmumu",
    "partition_id": "p0",
}

PLAIN = st.recursive(
    st.none()
    | st.booleans()
    | st.integers()
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(),
    lambda inner: (
        st.lists(inner, max_size=3) | st.dictionaries(st.text(), inner, max_size=3)
    ),
    max_leaves=10,
)

NOT_PLAIN = st.one_of(
    st.tuples(st.integers()),
    st.dictionaries(st.integers(), st.integers(), min_size=1, max_size=2),
    st.sampled_from([float("nan"), float("inf")]),
)


def _saved(value: Any, root: Path) -> list[Path]:
    outcome = save_json_payload(value, root=root, identity=IDENTITY)
    return [root / payload.path for payload in outcome.payloads]


@given(PLAIN)
def test_a_plain_value_loads_back_equal(value: Any) -> None:
    with tempfile.TemporaryDirectory() as folder:
        assert load_json_payload(_saved(value, Path(folder))) == value


@given(NOT_PLAIN)
def test_what_json_would_change_is_refused_naming_the_product(bad: Any) -> None:
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        with pytest.raises(ValueError, match=r"histogram.*stage\.Fill.*pt.*Zmumu"):
            save_json_payload({"k": bad}, root=root, identity=IDENTITY)
        assert list(root.iterdir()) == []


def test_a_refused_value_leaves_the_existing_payload_alone(tmp_path: Path) -> None:
    [path] = _saved({"entries": 1}, tmp_path)

    with pytest.raises(ValueError, match="tuple"):
        save_json_payload({"entries": (1,)}, root=tmp_path, identity=IDENTITY)

    assert load_json_payload([path]) == {"entries": 1}


def test_the_document_records_format_version_and_the_product_identity(
    tmp_path: Path,
) -> None:
    [path] = _saved([1, 2], tmp_path)

    assert json.loads(path.read_text(encoding="utf-8")) == {
        "format_version": PAYLOAD_FORMAT_VERSION,
        "identity": {
            "producer_node": "stage.Fill",
            "output_name": "pt",
            "product_kind": "histogram",
            "dataset_name": "Zmumu",
        },
        "value": [1, 2],
    }
    assert PAYLOAD_FORMAT_VERSION == "2"


def test_the_outcome_names_one_payload_with_its_name_and_role(tmp_path: Path) -> None:
    outcome = save_json_payload(
        {}, root=tmp_path / "set", identity=IDENTITY, name="cutflow.json", role="cuts"
    )

    [payload] = outcome.payloads
    assert (payload.path, payload.role) == ("cutflow.json", "cuts")
    assert (tmp_path / "set" / "cutflow.json").is_file()


def test_the_default_payload_is_product_json(tmp_path: Path) -> None:
    [payload] = save_json_payload({}, root=tmp_path, identity=IDENTITY).payloads

    assert (payload.path, payload.role) == ("product.json", "data")


def _write(tmp_path: Path, text: str) -> list[Path]:
    path = tmp_path / "product.json"
    path.write_text(text, encoding="utf-8")
    return [path]


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("{not json", "not valid JSON"),
        ("[1, 2]", "not a payload document"),
        ('{"format_version": "2"}', "not a payload document"),
        ('{"format_version": "1", "value": 1}', "format_version '1' is not '2'"),
        ('{"value": 1}', "format_version None is not '2'"),
    ],
)
def test_a_file_that_is_not_a_payload_is_refused_naming_the_path(
    tmp_path: Path, text: str, message: str
) -> None:
    with pytest.raises(ValueError, match=message) as caught:
        load_json_payload(_write(tmp_path, text))

    assert "product.json" in str(caught.value)


def _save_through_the_contract(
    value: Any, *, root: Path, params: dict[str, Any], identity: dict[str, Any]
) -> Any:
    return save_json_payload(value, root=root, identity=identity)


def _load_through_the_contract(
    root: Path,
    payloads: Sequence[Path],
    *,
    params: dict[str, Any],
    variant: str | None,
    locator: str | None,
) -> Any:
    return load_json_payload(payloads)


def test_a_capability_saves_and_restores_through_one_call_each(tmp_path: Path) -> None:
    capability = toy_capability(
        save=_save_through_the_contract, load=_load_through_the_contract
    )
    manifest = publish_toy_set(tmp_path, capability)

    restored = restore_products(manifest, registry=registry_with(capability))

    [value] = restored.products.values()
    assert value == {"entries": 3}
