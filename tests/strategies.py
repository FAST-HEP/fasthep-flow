"""Hypothesis strategies for the property tests.

Only pure data is generated here (artifact references, histogram counts, input rows);
properties live next to the unit tests of the code they check.
"""

from __future__ import annotations

from typing import Any

from hypothesis import strategies as st

from hepflow.model.io import ArtifactReference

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
