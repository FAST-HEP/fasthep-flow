from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class PartitionRef:
    """The dataset and partition a runtime context points at, read once.

    ``dataset_name`` is the context's ``dataset_name`` or else the partition's ``dataset``.
    ``id`` is the partition's ``id`` alone; ``key`` is its ``id`` or else its ``part`` (what a
    record or a component calls the partition); ``index`` is the number after the last ``_`` of
    its ``part``. Each is None when the context does not say.
    """

    dataset_name: str | None = None
    id: str | None = None
    key: str | None = None
    index: int | None = None

    @classmethod
    def from_partition(
        cls,
        partition: Mapping[str, Any] | None,
        *,
        dataset_name: Any = None,
    ) -> PartitionRef:
        partition = partition if isinstance(partition, Mapping) else {}
        name = dataset_name or partition.get("dataset")
        partition_id = partition.get("id")
        key = partition_id or partition.get("part")
        return cls(
            dataset_name=str(name) if name is not None else None,
            id=str(partition_id) if partition_id is not None else None,
            key=str(key) if key else None,
            index=_part_index(partition.get("part")),
        )

    @classmethod
    def from_ctx(cls, ctx: Mapping[str, Any] | None) -> PartitionRef:
        if ctx is None:
            return cls()
        return cls.from_partition(
            ctx.get("partition"), dataset_name=ctx.get("dataset_name")
        )


def _part_index(part: Any) -> int | None:
    text = str(part or "")
    if not text:
        return None
    try:
        return int(text.rsplit("_", 1)[-1])
    except ValueError:
        return None


__all__ = ["PartitionRef"]
