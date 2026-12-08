from __future__ import annotations

from collections.abc import Sequence

import pytest
from hypothesis import given
from hypothesis import strategies as st
from tests.builders import execution_node
from tests.strategies import artifact_references

from hepflow.model.io import ArtifactManifest, ArtifactReference
from hepflow.runtime.artifacts import merge_artifact_products

NODE = execution_node(
    "write.Selected", role="sink", impl="root_tree", outputs={"artifact": "artifact"}
)


def _merge(
    values: Sequence[object], dataset: str | None = None
) -> list[ArtifactManifest]:
    merged = merge_artifact_products(
        list(values), node=NODE, output_name="artifact", dataset_name=dataset
    )
    return merged if isinstance(merged, list) else [merged]


def _uris(manifests: list[ArtifactManifest]) -> list[str]:
    return sorted(part.uri for manifest in manifests for part in manifest.parts)


@given(parts=artifact_references(), data=st.data())
def test_merge_keeps_every_part_whatever_the_arrival_order(
    parts: list[ArtifactReference], data: st.DataObject
) -> None:
    shuffled = data.draw(st.permutations(parts))

    merged = _merge(list(shuffled))

    assert _uris(merged) == sorted(part.uri for part in parts)
    assert merged == _merge(list(parts))


@given(parts=artifact_references(datasets=st.just("data"), max_size=10), data=st.data())
def test_merging_merged_chunks_equals_merging_the_parts(
    parts: list[ArtifactReference], data: st.DataObject
) -> None:
    cut = data.draw(st.integers(min_value=0, max_value=len(parts)))
    chunks = [_merge(parts[:cut], "data"), _merge(parts[cut:], "data")]

    chunked = _merge([manifest for chunk in chunks for manifest in chunk], "data")

    assert chunked == _merge(parts, "data")


@given(parts=artifact_references(datasets=st.just("data")).filter(bool), data=st.data())
def test_merge_rejects_a_repeated_partition(
    parts: list[ArtifactReference], data: st.DataObject
) -> None:
    repeated = data.draw(st.sampled_from(parts))

    with pytest.raises(ValueError, match="Duplicate artifact reference"):
        _merge([*parts, repeated], "data")
