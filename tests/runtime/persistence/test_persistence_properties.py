from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml
from hypothesis import given
from hypothesis import strategies as st
from tests.strategies import payload_refs, product_manifests
from tests.toy_components.persistence import KIND_CFG

from hepflow.compiler.bundle import plan_hash
from hepflow.model.persistence import PersistenceSettings
from hepflow.model.product_manifest import PayloadRef, ProductManifest
from hepflow.model.products import BoundaryOutputSpec, ProductBoundaryPolicy
from hepflow.registry.loaders import runtime_registry_from_config
from hepflow.runtime.persistence.manifest import parse_manifest
from hepflow.runtime.persistence.save import product_folder
from hepflow.runtime.persistence.select import resolve_persistence

_names = st.text(max_size=6)


@given(ref=payload_refs)
def test_payload_ref_round_trips(ref: PayloadRef) -> None:
    assert PayloadRef.from_dict(ref.to_dict()) == ref


@given(manifest=product_manifests)
def test_product_manifest_round_trips_through_json(manifest: ProductManifest) -> None:
    text = json.dumps(manifest.to_dict())

    assert parse_manifest(json.loads(text)) == manifest


def _folder_key(
    node: str, output: str, dataset: str | None, partition: str | None
) -> tuple[str, ...]:
    # A missing dataset or partition is the folder "_"; that is the only way two
    # different arguments may share a folder.
    return (node, output, dataset or "_", partition or "_")


@given(
    a=st.tuples(_names, _names, st.none() | _names, st.none() | _names),
    b=st.tuples(_names, _names, st.none() | _names, st.none() | _names),
)
def test_product_folders_collide_only_for_the_same_product(
    a: tuple[Any, ...], b: tuple[Any, ...]
) -> None:
    root = Path("/store")
    folder_a, folder_b = product_folder(root, *a), product_folder(root, *b)

    assert (folder_a == folder_b) == (_folder_key(*a) == _folder_key(*b))
    assert folder_a.parent.parent.parent.parent == root
    assert ".." not in folder_a.parts


def _registry(representation: str) -> Any:
    handler = {
        "boundary": {"retain": True, "representation": representation},
        "combine": "tests.toy_components.products:combine_toy_histograms",
        "merge": "tests.toy_components.products:merge_toy_histograms",
        **KIND_CFG,
    }
    return runtime_registry_from_config({"product_handlers": {"histogram": handler}})


@given(
    mode=st.sampled_from(["off", "all", "selected"]),
    representation=st.sampled_from(["value", "persist"]),
    choice=st.sampled_from([None, True, False, "toy.counts"]),
)
def test_selection_follows_choice_then_mode_then_kind_default(
    mode: str, representation: str, choice: bool | str | None
) -> None:
    spec = BoundaryOutputSpec(
        node_id="stage.H",
        output_name="hist",
        kind="histogram",
        policy=ProductBoundaryPolicy(),
    )
    products = {} if choice is None else {"stage.H:hist": choice}

    selection = resolve_persistence(
        [spec],
        _registry(representation),
        PersistenceSettings(mode=mode, products=products),
    )

    wanted = mode != "off" and choice is not False
    wanted = wanted and (
        choice is not None or mode == "all" or representation == "persist"
    )
    assert (("stage.H", "hist") in selection.persisted) is wanted
    assert selection.not_persisted == []


_segment = st.text("abcdefgh", min_size=1, max_size=5)


def _plan_file(directory: Path, root: str, extra: str) -> Path:
    path = directory / "plan.yaml"
    document = {
        "context": {"project_root": root, "workflow_path": f"{root}/wf.yaml"},
        "nodes": [{"id": "stage.A", "params": {"file": f"{root}/data.root"}}],
        "extra": extra,
    }
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return path


@given(first=_segment, second=_segment, extra=_names)
def test_plan_hash_ignores_the_project_root_but_not_the_content(
    tmp_path_factory: Any, first: str, second: str, extra: str
) -> None:
    directory = tmp_path_factory.mktemp("plan")
    root_a, root_b = f"/nonexistent/{first}", f"/nonexistent/{second}"

    same_a = plan_hash(_plan_file(directory, root_a, extra), root_a)
    same_b = plan_hash(_plan_file(directory, root_b, extra), root_b)
    other = plan_hash(_plan_file(directory, root_a, extra + "x"), root_a)

    assert same_a == same_b
    assert other != same_a
