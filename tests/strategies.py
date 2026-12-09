"""Hypothesis strategies for the property tests.

Only pure data is generated here (artifact references, histogram counts, input rows);
properties live next to the unit tests of the code they check.
"""

from __future__ import annotations

from typing import Any

from hypothesis import strategies as st

from hepflow.model.io import ArtifactReference
from hepflow.model.persistence import StorageBinding, StorageCall
from hepflow.model.product_manifest import PayloadRef, ProductEntry, ProductManifest

DATASETS = st.sampled_from(["data", "mc", "signal"])


@st.composite
def artifact_references(
    draw: st.DrawFn, *, datasets: st.SearchStrategy[str] = DATASETS, max_size: int = 8
) -> list[ArtifactReference]:
    """Parts of one sink output; every (dataset, partition index) occurs once."""
    keys = draw(
        st.lists(
            st.tuples(datasets, st.integers(min_value=0, max_value=50)),
            unique=True,
            max_size=max_size,
        )
    )
    return [
        ArtifactReference(
            uri=f"root://store/{dataset}/part-{index}.root",
            product_kind="root_tree",
            producer_node="write.Selected",
            output_name="artifact",
            dataset_name=dataset,
            partition_id=f"events__{dataset}__{index}",
            partition_index=index,
        )
        for dataset, index in keys
    ]


entry_counts = st.lists(st.integers(min_value=0, max_value=10_000), min_size=1)


_scalars = st.one_of(
    st.none(), st.booleans(), st.integers(-100, 100), st.text(max_size=6)
)
_params = st.dictionaries(st.sampled_from(list("abcd")), _scalars, max_size=3)


@st.composite
def plan_docs(draw: st.DrawFn) -> dict[str, Any]:
    """A loaded plan whose nodes have distinct ids (the identity the diff keys on)."""
    ids = draw(st.lists(st.sampled_from(list("ABCDEF")), unique=True, max_size=5))
    return {
        "context": {"project_root": "/p", "labels": draw(_params)},
        "nodes": [
            {"id": f"stage.{node_id}", "role": "transform", "params": draw(_params)}
            for node_id in ids
        ],
    }


@st.composite
def input_rows(draw: st.DrawFn) -> list[dict[str, Any]]:
    """Manifest input rows with distinct (role, declared) and (role, resolved)."""
    declared = draw(st.lists(st.sampled_from(list("abcdefg")), unique=True, max_size=6))
    return [
        {
            "role": draw(st.sampled_from(["param:x.path", "resource:y.path"])),
            "declared": name,
            "resolved": f"/r/{name}",
            "origin": "root",
            "sha256": draw(st.text("0123456789abcdef", min_size=4, max_size=8)),
            "size": draw(st.integers(0, 1000)),
            "note": None,
        }
        for name in declared
    ]


def _names(max_size: int = 8) -> st.SearchStrategy[str]:
    # Non-blank: StorageBinding rejects blank names.
    return st.text(
        st.characters(blacklist_categories=("Z", "C")), min_size=1, max_size=max_size
    )


def storage_calls() -> st.SearchStrategy[StorageCall]:
    return st.builds(
        StorageCall,
        implementation=_names(),
        version=_names(3),
        params=st.dictionaries(st.sampled_from(list("ab")), _scalars, max_size=2),
    )


payload_refs = st.builds(
    PayloadRef,
    uri=_names(),
    size_bytes=st.integers(0, 10**9),
    sha256=st.text("0123456789abcdef", min_size=1, max_size=8),
    role=st.none() | _names(4),
)

storage_bindings = st.builds(
    StorageBinding,
    capability=_names(),
    capability_version=_names(3),
    container=_names(),
    save=storage_calls(),
    load=storage_calls(),
    variant=st.none() | _names(4),
    locator=st.none() | _names(4),
)

product_entries = st.builds(
    ProductEntry,
    producer_node=_names(),
    output_name=_names(),
    product_kind=_names(),
    scope=_names(4),
    storage=storage_bindings,
    payloads=st.lists(payload_refs, max_size=3).map(tuple),
    dataset_name=st.none() | _names(4),
)

product_manifests = st.builds(
    ProductManifest,
    plan_hash=_names(),
    root=_names(),
    products=st.lists(product_entries, max_size=3).map(tuple),
    evidence=_names(),
    evidence_sha256=st.text("0123456789abcdef", max_size=8),
)
