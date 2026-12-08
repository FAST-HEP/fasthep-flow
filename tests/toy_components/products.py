from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from hepflow.utils import write_json


def merge_toy_products(
    values: list[dict[str, Any]],
    *,
    node: Any,
    output_name: str,
    dataset_name: str | None = None,
) -> dict[str, Any] | list[dict[str, Any]]:
    del node, output_name, dataset_name
    if len(values) == 1:
        return values[0]
    return list(values)


def materialize_toy_product(
    value: dict[str, Any],
    *,
    node: Any,
    output_name: str,
    outdir: str | Path,
) -> dict[str, Any]:
    product_id = str(
        (node.meta or {}).get("stage_id") or node.id.removeprefix("stage.")
    )
    product_path = Path(outdir) / "artifacts" / "toy_products" / f"{product_id}.json"
    product_path.parent.mkdir(parents=True, exist_ok=True)
    write_json(value, product_path)
    return {
        "value": value,
        "items": [
            {
                "id": product_id,
                "path": product_path.relative_to(Path(outdir)).as_posix(),
                "producer": node.id,
            }
        ],
    }


TOY_PRODUCT_SPEC = {
    "name": "toy.product",
    "kind": "transform",
    "input": None,
    "params": {
        "dataset": {"required": False},
        "value": {"required": False, "default": "product"},
    },
    "result": {"product": "toy_product"},
    "execution": {"scope": "global"},
}


TOY_PRODUCT_PAIR_SPEC = {
    "name": "toy.product_pair",
    "kind": "transform",
    "input": None,
    "params": {},
    "result": {"pair": {"kind": "toy_pair"}},
    "execution": {"scope": "global"},
}


TOY_HIST_SPEC = {
    "name": "hep.hist",
    "kind": "transform",
    "input": {"name": "stream", "kind": "event_stream", "required": True},
    "params": {},
    "result": {"hist": {"kind": "histogram"}},
    "execution": {"scope": "partition"},
}


TOY_PRODUCT_CALLS: list[str] = []


def run_toy_product(
    *,
    dataset: str | None = None,
    value: str = "product",
    ctx: dict[str, Any] | None = None,
) -> dict[str, Any]:
    TOY_PRODUCT_CALLS.append(value)
    datasets = dict((ctx or {}).get("datasets") or {})
    dataset_record = datasets.get(dataset or "", {})
    return {
        "product": {
            "value": value,
            "dataset": dataset,
            "dataset_meta": dict(dataset_record.get("meta") or {}),
        }
    }


def run_toy_product_pair(
    *,
    left: dict[str, Any],
    right: dict[str, Any],
    ctx: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "pair": {
            "left": left,
            "right": right,
            "input_products": dict((ctx or {}).get("input_products") or {}),
        }
    }


def run_toy_hist(
    *,
    stream: dict[str, Any],
    ctx: dict[str, Any] | None = None,
    **params: Any,
) -> dict[str, Any]:
    del ctx, params
    return {"hist": {"entries": len(next(iter(stream.values()), []))}}


def merge_toy_histograms(
    values: list[dict[str, Any]],
    **kwargs: Any,
) -> dict[str, Any]:
    del kwargs
    return {"entries": sum(int(value.get("entries") or 0) for value in values)}


TOY_COMBINE_CALLS: list[tuple[Any, Any]] = []


def combine_toy_histograms(
    left: dict[str, Any],
    right: dict[str, Any],
    **kwargs: Any,
) -> dict[str, Any]:
    del kwargs
    TOY_COMBINE_CALLS.append((left, right))
    return {
        "entries": int(left.get("entries") or 0) + int(right.get("entries") or 0),
    }


def merge_toy_event_streams(
    values: list[dict[str, Any]],
    **kwargs: Any,
) -> dict[str, Any]:
    del kwargs
    TOY_EVENT_STREAM_MERGE_CALLS.append(list(values))
    merged: dict[str, list[Any]] = {}
    for value in values:
        for key, items in value.items():
            merged.setdefault(str(key), []).extend(list(items))
    return merged


TOY_EVENT_STREAM_MERGE_CALLS: list[list[dict[str, Any]]] = []


def fail_toy_event_stream_merge(
    values: list[dict[str, Any]],
    **kwargs: Any,
) -> dict[str, Any]:
    del values, kwargs
    raise AssertionError("event_stream merge should not be invoked")


def materialize_toy_histogram(
    value: dict[str, Any],
    *,
    node: Any,
    output_name: str,
    outdir: str | Path,
    **kwargs: Any,
) -> dict[str, Any]:
    del output_name, kwargs
    path = Path(outdir) / "artifacts" / "histograms" / f"{node.id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")
    return {
        "value": value,
        "items": [
            {
                "id": node.id,
                "path": str(path),
                "kind": "histogram",
            }
        ],
    }
