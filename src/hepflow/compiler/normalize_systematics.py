from __future__ import annotations

from copy import deepcopy
from typing import Any

from hepflow.compiler._validate import ensure_mapping, list_of_strings, optional_string
from hepflow.compiler.matrix import matrix_combinations, substitute_templates
from hepflow.model.workflow import (
    SystematicApplicability,
    SystematicsConfig,
    SystematicVariation,
    SystematicWeightRule,
)


def normalize_systematics(raw: Any) -> SystematicsConfig | None:
    if raw is None:
        return None
    raw = ensure_mapping(raw, "systematics")

    variations_raw = raw.get("variations", [])
    if not isinstance(variations_raw, list):
        raise ValueError("systematics.variations must be a list")

    profiles_raw = raw.get("profiles", [])
    if not isinstance(profiles_raw, list):
        raise ValueError("systematics.profiles must be a list")
    profiles = list_of_strings(profiles_raw, "systematics.profiles")

    variations: list[SystematicVariation] = []
    seen: set[str] = set()
    for idx, variation_raw in enumerate(variations_raw):
        variation_template = ensure_mapping(
            variation_raw, f"systematics.variations[{idx}]"
        )
        concrete_variations = _expand_variation_matrix(
            variation_template,
            f"systematics.variations[{idx}]",
        )
        for concrete_idx, variation in enumerate(concrete_variations):
            where = f"systematics.variations[{idx}]"
            if len(concrete_variations) > 1:
                where = f"{where}.matrix[{concrete_idx}]"
            name_raw = variation.get("name")
            if not isinstance(name_raw, str) or not name_raw.strip():
                raise ValueError(f"{where}.name is required")
            name = name_raw.strip()
            if name in seen:
                raise ValueError(f"duplicate systematics variation name: {name}")
            seen.add(name)

            variations.append(
                SystematicVariation(
                    name=name,
                    mode=_normalize_variation_mode(
                        variation.get("mode"),
                        f"{where}.mode",
                    ),
                    group=optional_string(variation.get("group"), f"{where}.group"),
                    direction=optional_string(
                        variation.get("direction"),
                        f"{where}.direction",
                    ),
                    metadata=_normalize_mapping_or_empty(
                        variation.get("metadata"),
                        f"{where}.metadata",
                    ),
                    applies_to=_normalize_systematic_applicability(
                        variation.get("applies_to"),
                        f"{where}.applies_to",
                    ),
                    requires=_normalize_optional_string_list(
                        variation.get("requires"),
                        f"{where}.requires",
                    ),
                    weight=_normalize_systematic_weight(
                        variation.get("weight"),
                        f"{where}.weight",
                    ),
                    replace=_normalize_string_mapping(
                        variation.get("replace"),
                        f"{where}.replace",
                    ),
                    datasets=_normalize_mapping_or_empty(
                        variation.get("datasets"),
                        f"{where}.datasets",
                    ),
                    anchor=optional_string(
                        variation.get("anchor", variation.get("stage")),
                        f"{where}.anchor",
                    ),
                    patch=_normalize_inline_patch(
                        variation,
                        where,
                    ),
                    stop_before=_normalize_optional_string_list(
                        variation.get("stop_before"),
                        f"{where}.stop_before",
                    ),
                    export=_normalize_string_mapping(
                        _export_fields(variation.get("export")),
                        f"{where}.export",
                    ),
                    matrix_origin=_normalize_mapping_or_empty(
                        variation.get("matrix_origin"),
                        f"{where}.matrix_origin",
                    ),
                    matrix_values=_normalize_mapping_or_empty(
                        variation.get("matrix_values"),
                        f"{where}.matrix_values",
                    ),
                ),
            )

    include_nominal = raw.get("include_nominal", False)
    if not isinstance(include_nominal, bool):
        raise ValueError("systematics.include_nominal must be a boolean")

    return SystematicsConfig(
        include_nominal=include_nominal,
        profiles=profiles,
        variations=variations,
    )


def _normalize_variation_mode(raw: Any, where: str) -> str:
    if raw is None:
        return "plan"
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{where} must be a non-empty string")
    mode = raw.strip()
    if mode not in {"plan", "inline"}:
        raise ValueError(f"{where} must be 'plan' or 'inline'")
    return mode


_MATRIX_TEMPLATE_FIELDS = {
    "name",
    "group",
    "direction",
    "metadata",
    "requires",
    "weight",
    "replace",
    "datasets",
    "anchor",
    "stage",
    "patch",
    "params",
    "stop_before",
    "export",
}


def _expand_variation_matrix(
    variation: dict[str, Any],
    where: str,
) -> list[dict[str, Any]]:
    matrix_raw = variation.get("matrix")
    if matrix_raw is None:
        concrete = dict(variation)
        concrete.pop("matrix", None)
        return [concrete]
    matrix = ensure_mapping(matrix_raw, f"{where}.matrix")
    if not matrix:
        raise ValueError(f"{where}.matrix must define at least one axis")

    axes: list[tuple[str, list[Any]]] = []
    for axis, values in matrix.items():
        if not isinstance(axis, str) or not axis.strip():
            raise ValueError(f"{where}.matrix axis names must be non-empty strings")
        if not isinstance(values, list):
            raise ValueError(f"{where}.matrix.{axis} must be a list")
        if not values:
            raise ValueError(f"{where}.matrix.{axis} must be a non-empty list")
        axes.append((axis, list(values)))

    if not axes:
        raise ValueError(f"{where}.matrix expands to zero variations")

    out: list[dict[str, Any]] = []
    for matrix_values in matrix_combinations(axes):
        concrete = _template_variation_fields(
            variation,
            matrix_values,
            where,
        )
        concrete.pop("matrix", None)
        concrete["matrix_origin"] = {"axes": deepcopy(matrix)}
        concrete["matrix_values"] = deepcopy(matrix_values)
        out.append(concrete)

    if not out:
        raise ValueError(f"{where}.matrix expands to zero variations")
    return out


def _template_variation_fields(
    variation: dict[str, Any],
    matrix_values: dict[str, Any],
    where: str,
) -> dict[str, Any]:
    concrete: dict[str, Any] = {}
    for key, value in variation.items():
        if key == "matrix":
            concrete[key] = deepcopy(value)
        elif key in _MATRIX_TEMPLATE_FIELDS:
            concrete[key] = substitute_templates(
                value, matrix_values, where, keep_objects=True
            )
        else:
            concrete[key] = deepcopy(value)
    return concrete


def _normalize_inline_patch(variation: dict[str, Any], where: str) -> dict[str, Any]:
    if "patch" in variation:
        patch = ensure_mapping(variation.get("patch"), f"{where}.patch")
        params = patch.get("params")
        if isinstance(params, dict) and set(patch) == {"params"}:
            return dict(params)
        return dict(patch)
    if "params" in variation:
        return ensure_mapping(variation.get("params"), f"{where}.params")
    return {}


def _export_fields(raw: Any) -> Any:
    if isinstance(raw, dict) and "fields" in raw:
        return raw.get("fields")
    return raw


def _normalize_systematic_applicability(
    raw: Any, where: str
) -> SystematicApplicability:
    if raw is None:
        return SystematicApplicability()
    if isinstance(raw, str):
        if not raw.strip():
            raise ValueError(f"{where} must be a non-empty string")
        return SystematicApplicability(eventtypes=[raw.strip()])
    if not isinstance(raw, dict):
        raise ValueError(f"{where} must be a string or mapping")

    eventtypes = _normalize_optional_string_or_list(
        raw.get("eventtypes"), f"{where}.eventtypes"
    )
    datasets = _normalize_optional_string_or_list(
        raw.get("datasets"), f"{where}.datasets"
    )
    return SystematicApplicability(eventtypes=eventtypes, datasets=datasets)


def _normalize_systematic_weight(raw: Any, where: str) -> SystematicWeightRule:
    if raw is None:
        return SystematicWeightRule()
    raw = ensure_mapping(raw, where)
    multiply = _normalize_optional_string_or_list(
        raw.get("multiply"), f"{where}.multiply"
    )
    return SystematicWeightRule(multiply=multiply)


def _normalize_mapping_or_empty(raw: Any, where: str) -> dict[str, Any]:
    if raw is None:
        return {}
    raw = ensure_mapping(raw, where)
    return dict(raw)


def _normalize_string_mapping(raw: Any, where: str) -> dict[str, str]:
    if raw is None:
        return {}
    raw = ensure_mapping(raw, where)
    out: dict[str, str] = {}
    for key, value in raw.items():
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{where} keys must be non-empty strings")
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{where}[{key!r}] must be a non-empty string")
        out[key] = value
    return out


def _normalize_optional_string_list(raw: Any, where: str) -> list[str]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(f"{where} must be a list")
    return list_of_strings(raw, where)


def _normalize_optional_string_or_list(raw: Any, where: str) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, str):
        if not raw.strip():
            raise ValueError(f"{where} must be a non-empty string")
        return [raw.strip()]
    if not isinstance(raw, list):
        raise ValueError(f"{where} must be a string or list")
    return list_of_strings(raw, where)
