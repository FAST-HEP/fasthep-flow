from __future__ import annotations

from copy import deepcopy
from typing import Any


def _expand_hist_dataset_axis(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    dataset_axis = params.pop("dataset_axis", None)
    axes = list(params.get("axes") or [])

    if dataset_axis is True:
        axes = [
            {
                "name": "dataset",
                "type": "category",
                "source": "dataset_name",
                "bins": None,
            },
            *axes,
        ]
    elif isinstance(dataset_axis, dict):
        axes = [dataset_axis, *axes]
    elif dataset_axis in (None, False):
        pass
    else:
        raise TypeError("dataset_axis must be true, false, null, or an axis mapping")

    params["axes"] = axes
    return params


def _expand_hist_variation_axis(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    variations = params.get("variations")
    if variations is None:
        return params
    if not isinstance(variations, dict):
        raise TypeError("hist variations must be a mapping")

    axis_name = str(variations.get("axis") or "variation")
    axes = list(params.get("axes") or [])
    if axis_name not in {
        str(axis.get("name")) for axis in axes if isinstance(axis, dict)
    }:
        weights = variations.get("weights")
        bins = None
        if isinstance(weights, dict):
            bins = [str(key) for key in weights]
        axes = [
            *axes,
            {
                "name": axis_name,
                "type": "category",
                "source": "__variation__",
                "bins": bins,
            },
        ]
    params["axes"] = axes
    return params


def canonicalize_hist_params(params: dict[str, Any]) -> dict[str, Any]:
    params = dict(params)
    params = _expand_hist_dataset_axis(params)
    params = _expand_hist_variation_axis(params)

    weight_expr = params.get("weight_expr")
    if weight_expr is not None or params.get("variations") is not None:
        if "storage" not in params:
            params["storage"] = "weighted"
    elif "storage" not in params:
        params["storage"] = "count"

    return params


def infer_render_axes_from_hist(
    render_spec: dict[str, Any],
    hist_params: dict[str, Any],
) -> dict[str, Any]:
    spec = deepcopy(render_spec)
    axes = dict(spec.get("axes") or {})
    hist_axes = list(hist_params.get("axes") or [])

    plot_axes = [
        ax
        for ax in hist_axes
        if ax.get("source") != "dataset_name" and ax.get("name") != "dataset"
    ]

    if plot_axes and "x" not in axes:
        axes["x"] = _render_axis_from_hist_axis(plot_axes[0])

    if len(plot_axes) >= 2 and "y" not in axes:
        axes["y"] = _render_axis_from_hist_axis(plot_axes[1])
    elif "y" not in axes:
        axes["y"] = {"name": "events", "label": "Events"}

    if len(plot_axes) >= 2 and "z" not in axes:
        axes["z"] = {"name": "events", "label": "Events"}

    spec["axes"] = axes
    return spec


def _render_axis_from_hist_axis(axis: dict[str, Any]) -> dict[str, Any]:
    out = {
        "name": axis["name"],
        "label": axis.get("label") or axis["name"],
    }
    bins = axis.get("bins")
    if isinstance(bins, dict) and "low" in bins and "high" in bins:
        out["limits"] = [bins["low"], bins["high"]]
    return out
