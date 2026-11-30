from __future__ import annotations

import re
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

from hepflow.compiler.artifacts import write_plan_artifacts
from hepflow.compiler.dataset_units import publish_if_absent
from hepflow.compiler.normalized_view import NormalizedView
from hepflow.compiler.per_dataset import per_dataset_enabled
from hepflow.compiler.plan import build_plan_from_normalized
from hepflow.model.plan import ExecutionPlan
from hepflow.utils import write_yaml


@dataclass(slots=True)
class VariationContext:
    name: str
    group: str | None = None
    direction: str | None = None
    is_nominal: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        data = {
            "name": self.name,
            "is_nominal": self.is_nominal,
        }
        if self.group is not None:
            data["group"] = self.group
        if self.direction is not None:
            data["direction"] = self.direction
        data.update(deepcopy(self.metadata))
        return data


@dataclass(slots=True)
class ExpandedWorkflow:
    variation: VariationContext
    workflow: dict[str, Any]


def expand_systematics(normalized: dict[str, Any]) -> list[ExpandedWorkflow]:
    """Expand a normalized workflow into variation-tagged copies."""
    view = NormalizedView.from_mapping(normalized)
    if view.systematics_malformed:
        raise ValueError("systematics must be a mapping")
    systematics = view.systematics
    if systematics is None:
        return [_expanded_nominal(normalized)]

    expanded: list[ExpandedWorkflow] = []
    if systematics.get("include_nominal") is True:
        expanded.append(_expanded_nominal(normalized))

    variations = systematics.get("variations") or []
    if not isinstance(variations, list):
        raise ValueError("systematics.variations must be a list")

    for raw_variation in variations:
        if not isinstance(raw_variation, dict):
            raise ValueError("systematics.variations entries must be mappings")
        if _variation_mode(raw_variation) == "inline":
            continue
        variation = _variation_context(raw_variation)
        workflow = deepcopy(normalized)
        workflow["variation"] = variation.to_dict()
        _apply_dataset_replacements(workflow, variation)
        _apply_field_replacements(workflow, variation)
        _apply_weight_variation(workflow, variation)
        expanded.append(ExpandedWorkflow(variation=variation, workflow=workflow))

    return expanded


def has_separate_plan_systematics(normalized: dict[str, Any]) -> bool:
    systematics = NormalizedView.from_mapping(normalized).systematics
    if systematics is None:
        return False
    variations = systematics.get("variations") or []
    return any(
        isinstance(variation, dict) and _variation_mode(variation) != "inline"
        for variation in variations
    )


def _stages(workflow: dict[str, Any]) -> list[dict[str, Any]]:
    """The mapping entries of ``analysis.stages``; empty when the block is absent or malformed."""
    analysis = workflow.get("analysis") or {}
    if not isinstance(analysis, dict):
        return []
    stages = analysis.get("stages") or []
    if not isinstance(stages, list):
        return []
    return [stage for stage in stages if isinstance(stage, dict)]


def _record_rewrites(
    workflow: dict[str, Any],
    variation: VariationContext,
    kind: str,
    rewrites: list[dict[str, Any]],
) -> None:
    """Add ``rewrites`` to ``variation.rewrites[kind]`` of the workflow; nothing when empty."""
    if not rewrites:
        return
    variation_block = workflow.setdefault("variation", variation.to_dict())
    if isinstance(variation_block, dict):
        variation_block.setdefault("rewrites", {})[kind] = rewrites


def _apply_weight_variation(
    workflow: dict[str, Any], variation: VariationContext
) -> None:
    multipliers = _weight_multipliers(variation)
    if not multipliers:
        return

    rewrites: list[dict[str, Any]] = []
    for stage in _stages(workflow):
        params = stage.get("params")
        if not isinstance(params, dict) or params.get("weight_expr") is None:
            continue
        original = params["weight_expr"]
        rewritten = _multiply_weight_expr(str(original), multipliers)
        params["weight_expr"] = rewritten
        rewrites.append(
            {
                "stage": str(stage.get("id") or ""),
                "original": original,
                "rewritten": rewritten,
                "multipliers": list(multipliers),
            }
        )
    _record_rewrites(workflow, variation, "weight_expr", rewrites)


def _apply_dataset_replacements(
    workflow: dict[str, Any], variation: VariationContext
) -> None:
    replacements = _dataset_replacements(variation)
    if not replacements:
        return

    data = workflow.get("data") or {}
    if not isinstance(data, dict):
        return
    datasets = data.get("datasets") or []
    if not isinstance(datasets, list):
        return

    datasets_by_name = {
        dataset.get("name"): dataset
        for dataset in datasets
        if isinstance(dataset, dict) and isinstance(dataset.get("name"), str)
    }
    rewrites: list[dict[str, Any]] = []
    replacement_names = set(replacements.values())
    rewritten_datasets: list[dict[str, Any]] = []

    for dataset in datasets:
        name = dataset.get("name") if isinstance(dataset, dict) else None
        if not isinstance(name, str):
            rewritten_datasets.append(dataset)
            continue

        replacement_name = replacements.get(name)
        if replacement_name is None:
            if name not in replacement_names:
                rewritten_datasets.append(dataset)
            continue

        replacement_dataset = datasets_by_name.get(replacement_name)
        if replacement_dataset is None:
            raise ValueError(
                f"Systematic variation {variation.name!r} replaces dataset "
                f"{name!r} with {replacement_name!r}, but replacement dataset "
                "was not found in data.datasets."
            )

        rewritten = deepcopy(replacement_dataset)
        rewritten["name"] = name
        rewritten["group"] = dataset.get("group", rewritten.get("group", name))
        rewritten["meta"] = {
            **dict(rewritten.get("meta") or {}),
            "systematic_replacement": {
                "nominal_dataset": name,
                "replacement_dataset": replacement_name,
            },
        }
        rewritten_datasets.append(rewritten)
        rewrites.append({"dataset": name, "replacement": replacement_name})

    data["datasets"] = rewritten_datasets
    _record_rewrites(workflow, variation, "datasets", rewrites)


def _apply_field_replacements(
    workflow: dict[str, Any], variation: VariationContext
) -> None:
    replacements = _str_map(variation.metadata.get("replace"))
    if not replacements:
        return

    rewriter = _FieldRewriter(replacements)
    for stage in _stages(workflow):
        params = stage.get("params")
        if not isinstance(params, dict):
            continue
        rewriter.stage_id = str(stage.get("id") or "")
        rewriter.expression(params, "weight_expr")
        rewriter.selection(params)
        rewriter.variables(params)
        rewriter.axes(params)
        rewriter.exact(params, "source")
    _record_rewrites(workflow, variation, "fields", rewriter.rewrites)


def make_systematic_plan_files(
    normalized: dict[str, Any],
    *,
    outdir: Path,
    chunk_size: int | None = None,
    snapshot: bool = False,
    dataset: str | None = None,
    invocation: Mapping[str, Any] | None = None,
) -> ExecutionPlan:
    expanded = expand_systematics(normalized)
    if not expanded:
        raise ValueError("systematics expansion produced no workflows")

    compile_path = outdir / "compile"
    first_plan: ExecutionPlan | None = None
    variation_summaries: list[dict[str, Any]] = []
    summary: dict[str, Any] = {
        "include_nominal": bool(
            (NormalizedView.from_mapping(normalized).systematics or {}).get(
                "include_nominal", False
            )
        ),
        "variations": variation_summaries,
    }

    for item in expanded:
        variation_name = item.variation.name
        variation_dir = compile_path / variation_name
        variation_dir.mkdir(parents=True, exist_ok=True)

        graph, plan = build_plan_from_normalized(
            item.workflow,
            chunk_size=chunk_size,
            dataset=dataset,
        )
        if first_plan is None:
            first_plan = plan

        write_plan_artifacts(
            plan=plan,
            graph=graph,
            outdir=outdir,
            normalized=item.workflow,
            chunk_size=chunk_size,
            snapshot=snapshot,
            dataset=dataset,
            invocation=invocation,
        )

        variation_summary = item.variation.to_dict()
        variation_summary["plan"] = str(
            (variation_dir / "plan.yaml").relative_to(outdir)
        )
        variation_summaries.append(variation_summary)

    if per_dataset_enabled(NormalizedView.from_mapping(normalized).execution):
        # Compiles of other datasets publish the same summary into this root.
        publish_if_absent(
            compile_path / "systematics.yaml",
            yaml.safe_dump(summary, sort_keys=False).encode("utf-8"),
        )
    else:
        write_yaml(summary, str(compile_path / "systematics.yaml"))
    if first_plan is None:
        raise ValueError("systematics expansion produced no plans")
    return first_plan


def _expanded_nominal(normalized: dict[str, Any]) -> ExpandedWorkflow:
    variation = VariationContext(name="nominal", is_nominal=True)
    workflow = deepcopy(normalized)
    workflow["variation"] = variation.to_dict()
    return ExpandedWorkflow(variation=variation, workflow=workflow)


def _variation_context(raw_variation: dict[str, Any]) -> VariationContext:
    name = raw_variation.get("name")
    if not isinstance(name, str) or not name.strip():
        raise ValueError("systematics.variations[].name is required")

    group = raw_variation.get("group")
    direction = raw_variation.get("direction")
    metadata = {
        key: deepcopy(value)
        for key, value in raw_variation.items()
        if key not in {"name", "group", "direction", "mode"}
    }
    return VariationContext(
        name=name.strip(),
        group=group if isinstance(group, str) else None,
        direction=direction if isinstance(direction, str) else None,
        is_nominal=False,
        metadata=metadata,
    )


def _variation_mode(raw_variation: dict[str, Any]) -> str:
    return str(raw_variation.get("mode") or "plan")


def _weight_multipliers(variation: VariationContext) -> list[str]:
    weight = variation.metadata.get("weight")
    if not isinstance(weight, dict):
        return []
    multiply = weight.get("multiply") or []
    if not isinstance(multiply, list):
        return []
    return [item.strip() for item in multiply if isinstance(item, str) and item.strip()]


def _multiply_weight_expr(weight_expr: str, multipliers: list[str]) -> str:
    pieces = [f"({weight_expr})"]
    pieces.extend(f"({multiplier})" for multiplier in multipliers)
    return " * ".join(pieces)


def _str_map(raw: Any) -> dict[str, str]:
    """The entries of ``raw`` that map a non-empty string to a non-empty string."""
    if not isinstance(raw, dict):
        return {}
    return {
        key: value
        for key, value in raw.items()
        if isinstance(key, str)
        and key.strip()
        and isinstance(value, str)
        and value.strip()
    }


def _dataset_replacements(variation: VariationContext) -> dict[str, str]:
    datasets = variation.metadata.get("datasets")
    return _str_map(datasets.get("replace")) if isinstance(datasets, dict) else {}


@dataclass(slots=True)
class _FieldRewriter:
    """Rewrites field names in the params of one stage at a time and records each change."""

    replacements: dict[str, str]
    rewrites: list[dict[str, Any]] = field(default_factory=list)
    stage_id: str = ""

    def expression(self, params: dict[str, Any], key: str) -> None:
        original = params.get(key)
        if isinstance(original, str):
            params[key] = self._text(original)

    def selection(self, params: dict[str, Any]) -> None:
        selection = params.get("selection")
        if isinstance(selection, str):
            self.expression(params, "selection")
        elif isinstance(selection, list):
            params["selection"] = [
                self._text(item) if isinstance(item, str) else item
                for item in selection
            ]

    def variables(self, params: dict[str, Any]) -> None:
        variables = params.get("variables")
        for variable in variables if isinstance(variables, list) else []:
            if isinstance(variable, dict):
                self.expression(variable, "expr")

    def axes(self, params: dict[str, Any]) -> None:
        axes = params.get("axes")
        for axis in axes if isinstance(axes, list) else []:
            if isinstance(axis, dict):
                self.exact(axis, "source")

    def exact(self, params: dict[str, Any], key: str) -> None:
        original = params.get(key)
        if not isinstance(original, str):
            return
        rewritten = self.replacements.get(original)
        if rewritten is None:
            return
        params[key] = rewritten
        self._append(original, rewritten, {original: rewritten})

    def _text(self, original: str) -> str:
        rewritten, used = _replace_expression_tokens(original, self.replacements)
        if rewritten != original:
            self._append(original, rewritten, used)
        return rewritten

    def _append(self, original: str, rewritten: str, used: dict[str, str]) -> None:
        self.rewrites.append(
            {
                "stage": self.stage_id,
                "original": original,
                "rewritten": rewritten,
                "replacements": dict(used),
            }
        )


def _replace_expression_tokens(
    expression: str, replacements: dict[str, str]
) -> tuple[str, dict[str, str]]:
    rewritten = expression
    used: dict[str, str] = {}
    for source, target in replacements.items():
        pattern = re.compile(rf"(?<![A-Za-z0-9_]){re.escape(source)}(?![A-Za-z0-9_])")
        rewritten, count = pattern.subn(target, rewritten)
        if count:
            used[source] = target
    return rewritten, used
