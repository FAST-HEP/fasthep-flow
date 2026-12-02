# normalize.py
from __future__ import annotations

from dataclasses import fields
from typing import Any

from hepflow.compiler._validate import ensure_mapping, list_of_strings
from hepflow.compiler.execution import (
    normalize_global_execution,
    normalize_stage_execution,
    validate_stage_execution_resource_references,
)
from hepflow.compiler.normalize_registry import normalize_registry
from hepflow.compiler.normalize_systematics import normalize_systematics
from hepflow.compiler.profiles import normalize_profile_names
from hepflow.model.applicability import normalize_node_applicability
from hepflow.model.defaults import (
    DEFAULT_DATASET_EVENTTYPE,
    DEFAULT_JOIN_ON_MISMATCH,
    DEFAULT_STREAM_TYPE,
)
from hepflow.model.workflow import (
    DataBlock,
    DatasetSpec,
    FieldSpec,
    JoinInputSpec,
    NormalizedWorkflow,
    RootTreeSourceSpec,
    ZipJoinSpec,
    inject_default_events_source,
)
from hepflow.registry.defaults import (
    builtin_registry,
)


def normalize_workflow(doc: dict[str, Any]) -> dict[str, Any]:
    doc = ensure_mapping(doc, "document")
    if "sinks" in doc:
        raise ValueError(
            "Top-level 'sinks' is not supported. Attach a writer to an "
            "analysis stage with 'analysis.stages[].write' instead."
        )
    version = str(doc.get("version", "1.0"))
    data = _normalize_data(doc.get("data") or {}, doc.get("datasets"))

    sources_raw = doc.get("sources")
    sources = _normalize_sources(sources_raw)

    if not sources and sources_raw is None:
        # Implicit: lowering drops it when no stage needs an event stream (source-less workflows).
        sources["events"] = {
            **inject_default_events_source(data.defaults).to_dict(),
            "implicit": True,
        }

    joins = _normalize_joins(doc.get("joins"))
    fields = _normalize_fields(doc.get("fields"))
    styles = _normalize_styles(doc.get("styles"))
    outputs = _normalize_outputs(doc.get("outputs"))
    observers = _normalize_top_level_observers(doc.get("observers"))
    reports = _normalize_reports(doc.get("reports"))

    analysis = doc.get("analysis") or {}
    analysis = ensure_mapping(analysis, "analysis")

    primary = doc.get("primary_stream")
    primary_stream = str(primary) if primary is not None else None

    use = {
        "profiles": normalize_profile_names(
            ensure_mapping(doc.get("use") or {}, "use").get("profiles")
        )
    }
    execution = normalize_global_execution(doc.get("execution"))
    analysis = _normalize_analysis_execution(analysis)
    validate_stage_execution_resource_references(
        list(analysis.get("stages") or []),
        execution["resources"],
        execution["pools"],
    )
    systematics = normalize_systematics(doc.get("systematics"))

    registry_cfg = normalize_registry(doc.get("registry"))
    merged_registry_cfg = builtin_registry(registry_cfg)

    norm = NormalizedWorkflow(
        version=version,
        data=data,
        sources=sources,
        joins=joins,
        fields=fields,
        styles=styles,
        outputs=outputs,
        observers=observers,
        reports=reports,
        analysis=analysis,
        primary_stream=primary_stream,
        use=use,
        execution=execution,
        registry=merged_registry_cfg,
        systematics=systematics,
    )
    return norm.to_dict()


def _normalize_reports(raw: Any) -> list[dict[str, Any]]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError("reports must be a list")

    reports: list[dict[str, Any]] = []
    for idx, item_raw in enumerate(raw):
        item = ensure_mapping(item_raw, f"reports[{idx}]")
        report_id = _required_string(item.get("id"), f"reports[{idx}].id")
        op = _required_string(item.get("op"), f"reports[{idx}].op")
        source = _required_string(item.get("source"), f"reports[{idx}].source")
        template = item.get("template")
        if template is not None:
            template = _required_string(template, f"reports[{idx}].template")
        outputs_raw = item.get("outputs")
        if not isinstance(outputs_raw, list) or not outputs_raw:
            raise ValueError(f"reports[{idx}].outputs must be a non-empty list")
        outputs: list[dict[str, str]] = []
        for output_idx, output_raw in enumerate(outputs_raw):
            output = ensure_mapping(output_raw, f"reports[{idx}].outputs[{output_idx}]")
            outputs.append(
                {
                    "path": _required_string(
                        output.get("path"),
                        f"reports[{idx}].outputs[{output_idx}].path",
                    ),
                    "format": _required_string(
                        output.get("format"),
                        f"reports[{idx}].outputs[{output_idx}].format",
                    ),
                }
            )
        reports.append(
            {
                "id": report_id,
                "op": op,
                "source": source,
                "template": template,
                "outputs": outputs,
            }
        )
    return reports


def _normalize_data(data: dict[str, Any], datasets_include: Any = None) -> DataBlock:
    data = ensure_mapping(data, "data")
    defaults = ensure_mapping(data.get("defaults") or {}, "data.defaults")
    datasets_raw = _normalize_dataset_collection(
        datasets_include, "datasets"
    ) + _normalize_dataset_collection(data.get("datasets"), "data.datasets")
    datasets = _normalize_datasets(datasets_raw, data_defaults=defaults)
    return DataBlock(defaults=defaults, datasets=datasets)


def _normalize_dataset_collection(raw: Any, where: str) -> list[dict[str, Any]]:
    if raw is None:
        return []
    if isinstance(raw, list):
        return list(raw)
    if isinstance(raw, dict):
        out: list[dict[str, Any]] = []
        for name, spec_raw in raw.items():
            spec = ensure_mapping(spec_raw, f"{where}.{name}")
            item = dict(spec)
            item.setdefault("name", str(name))
            out.append(item)
        return out
    raise ValueError(f"{where} must be a list or mapping")


def _normalize_datasets(
    datasets: Any, data_defaults: dict[str, Any]
) -> list[DatasetSpec]:
    if not isinstance(datasets, list):
        raise ValueError("data.datasets must be a list")
    norm_datasets: list[DatasetSpec] = []
    known = {f.name for f in fields(DatasetSpec)} - {"meta"}
    for i, ds_raw in enumerate(datasets):
        ds = ensure_mapping(ds_raw, f"data.datasets[{i}]")
        name = ds.get("name")
        files = ds.get("files")
        if not isinstance(files, list):
            raise ValueError(f"data.datasets[{i}].files must be a list")
        meta = {k: v for k, v in ds.items() if k not in known and v is not None}
        norm_datasets.append(
            DatasetSpec(
                name=str(name) if name else "",
                files=files,
                nevents=ds.get("nevents"),
                file_nevents=ds.get("file_nevents"),
                chunk_size=ds.get("chunk_size"),
                eventtype=str(
                    ds.get(
                        "eventtype",
                        data_defaults.get("eventtype", DEFAULT_DATASET_EVENTTYPE),
                    )
                ),
                group=ds.get("group"),
                meta=meta,
            )
        )
    return norm_datasets


def _normalize_sources(sources: Any) -> dict[str, dict[str, Any]]:
    # If sources are provided explicitly, preserve them.
    if sources is None:
        sources = {}
    sources = ensure_mapping(sources, "sources")

    out: dict[str, dict[str, Any]] = {}
    for sid, spec_raw in sources.items():
        spec = ensure_mapping(spec_raw, f"sources.{sid}")
        kind = str(spec.get("kind", "root_tree")).strip()
        if not kind:
            raise ValueError(f"sources.{sid}.kind must be a non-empty string")
        if kind == "root_tree":
            tree = spec.get("tree")
            if not tree:
                raise ValueError(f"sources.{sid} missing tree")
            source = RootTreeSourceSpec(
                kind="root_tree",
                tree=str(tree),
                stream_type=str(spec.get("stream_type", DEFAULT_STREAM_TYPE)),
            ).to_dict()
            for optional_key in ("branches", "missing_branches", "start", "stop"):
                if optional_key in spec:
                    source[optional_key] = spec[optional_key]
            out[str(sid)] = source
            continue

        out[str(sid)] = {
            **dict(spec),
            "kind": kind,
            "stream_type": str(spec.get("stream_type", DEFAULT_STREAM_TYPE)),
        }

    return out


def _normalize_joins(joins_raw: Any) -> dict[str, ZipJoinSpec]:
    if joins_raw is None:
        return {}
    joins_raw = ensure_mapping(joins_raw, "joins")
    joins: dict[str, ZipJoinSpec] = {}
    for jid, join_raw in joins_raw.items():
        join = ensure_mapping(join_raw, f"joins.{jid}")
        kind = join.get("kind", "zip")
        if kind != "zip":
            raise ValueError(f"joins.{jid}.kind must be zip (v2.1)")
        inputs_raw = join.get("inputs")
        if not isinstance(inputs_raw, list) or not inputs_raw:
            raise ValueError(f"joins.{jid}.inputs must be a non-empty list")
        inputs: list[JoinInputSpec] = []
        for item_raw in inputs_raw:
            if isinstance(item_raw, str):
                inputs.append(JoinInputSpec(source=item_raw, prefix=item_raw))
            else:
                item = ensure_mapping(item_raw, f"joins.{jid}.inputs[]")
                src = item.get("source")
                if not src:
                    raise ValueError(f"joins.{jid}.inputs[] missing source")
                pref = item.get("prefix") or src
                inputs.append(JoinInputSpec(source=str(src), prefix=str(pref)))
        joins[str(jid)] = ZipJoinSpec(
            inputs=inputs,
            on_mismatch=str(join.get("on_mismatch", DEFAULT_JOIN_ON_MISMATCH)),
        )
    return joins


def _normalize_fields(fields_raw: Any) -> dict[str, FieldSpec]:
    if fields_raw is None:
        return {}
    fields_raw = ensure_mapping(fields_raw, "fields")
    fields: dict[str, FieldSpec] = {}
    for alias, field_raw in fields_raw.items():
        field = ensure_mapping(field_raw, f"fields.{alias}")
        fields[str(alias)] = FieldSpec(
            stream=field.get("stream", ""), branch=field.get("branch", "")
        )
    return fields


def _normalize_styles(styles: Any) -> dict[str, dict[str, Any]]:
    if styles is None:
        return {}
    styles = ensure_mapping(styles, "styles")
    out: dict[str, dict[str, Any]] = {}
    for name, spec_raw in styles.items():
        if not isinstance(name, str) or not name:
            raise ValueError("styles keys must be non-empty strings")
        spec = ensure_mapping(spec_raw, f"styles.{name}")
        out[name] = dict(spec)
    return out


def _normalize_outputs(outputs: Any) -> dict[str, dict[str, Any]]:
    if outputs is None:
        return {}
    outputs = ensure_mapping(outputs, "outputs")
    normalized: dict[str, dict[str, Any]] = {}
    for name, spec_raw in outputs.items():
        if not isinstance(name, str) or not name.strip():
            raise ValueError("outputs keys must be non-empty strings")
        spec = ensure_mapping(spec_raw, f"outputs.{name}")
        tree = spec.get("tree")
        if not isinstance(tree, str) or not tree.strip():
            raise ValueError(f"outputs.{name}.tree must be a non-empty string")
        keep = spec.get("keep")
        if not isinstance(keep, list) or not keep:
            raise ValueError(f"outputs.{name}.keep must be a non-empty list")
        normalized_keep = list_of_strings(
            keep,
            f"outputs.{name}.keep",
        )
        normalized[name] = {
            "tree": tree.strip(),
            "keep": normalized_keep,
        }
    return normalized


def _normalize_top_level_observers(observers_raw: Any) -> list[dict[str, Any]]:
    if observers_raw is None:
        return []
    if not isinstance(observers_raw, list):
        raise ValueError("observers must be a list")

    out: list[dict[str, Any]] = []
    for idx, observer_raw in enumerate(observers_raw):
        observer = ensure_mapping(observer_raw, f"observers[{idx}]")
        kind = observer.get("kind")
        if not isinstance(kind, str) or not kind.strip():
            raise ValueError(f"observers[{idx}].kind must be a non-empty string")

        at_raw = observer.get("at")
        if isinstance(at_raw, str):
            at = [at_raw]
        elif isinstance(at_raw, list):
            at = []
            for at_idx, item in enumerate(at_raw):
                if not isinstance(item, str) or not item.strip():
                    raise ValueError(
                        f"observers[{idx}].at[{at_idx}] must be a non-empty string"
                    )
                at.append(item)
        else:
            raise ValueError(f"observers[{idx}].at must be a string or list of strings")

        out.append(
            {
                **dict(observer),
                "kind": kind.strip(),
                "at": at,
            }
        )

    return out


def _normalize_analysis_execution(analysis: dict[str, Any]) -> dict[str, Any]:
    analysis = dict(analysis)
    stages_raw = analysis.get("stages")
    if stages_raw is None:
        return analysis
    if not isinstance(stages_raw, list):
        raise ValueError("analysis.stages must be a list")

    stages: list[Any] = []
    for idx, stage_raw in enumerate(stages_raw):
        if not isinstance(stage_raw, dict):
            raise ValueError(f"analysis.stages[{idx}] must be a mapping")
        stage = dict(stage_raw)
        if "role" in stage:
            role = _required_string(stage.get("role"), f"analysis.stages[{idx}].role")
            if role not in {"transform", "sink", "source"}:
                raise ValueError(
                    f"analysis.stages[{idx}].role must be one of "
                    "'transform', 'sink', or 'source'"
                )
            stage["role"] = role
        if "needs" in stage:
            stage["needs"] = _normalize_stage_needs(
                stage.get("needs"),
                where=f"analysis.stages[{idx}].needs",
            )
        if "applies_to" in stage:
            applicability = normalize_node_applicability(
                stage.get("applies_to"),
                where=f"analysis.stages[{idx}]",
            )
            if applicability is not None:
                stage["applies_to"] = applicability
            else:
                stage.pop("applies_to", None)
        if "execution" in stage:
            stage_execution = normalize_stage_execution(stage.get("execution"))
            if stage_execution is not None:
                stage["execution"] = stage_execution
            else:
                stage.pop("execution", None)
        stages.append(stage)
    analysis["stages"] = stages
    _validate_stage_needs(stages)
    return analysis


def _normalize_stage_needs(raw: Any, *, where: str) -> list[str]:
    if isinstance(raw, str):
        raw = [raw]
    if not isinstance(raw, list):
        raise ValueError(f"{where} must be a list of stage ids")

    needs: list[str] = []
    seen: set[str] = set()
    for idx, item in enumerate(raw):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{where}[{idx}] must be a non-empty stage id string")
        stage_id = item.strip()
        if stage_id in seen:
            raise ValueError(f"{where} contains duplicate stage id {stage_id!r}")
        seen.add(stage_id)
        needs.append(stage_id)
    return needs


def _validate_stage_needs(stages: list[Any]) -> None:
    stage_ids: list[str] = []
    for stage in stages:
        if not isinstance(stage, dict):
            continue
        raw_stage_id = stage.get("id")
        if not isinstance(raw_stage_id, str) or not raw_stage_id.strip():
            continue
        stage_ids.append(raw_stage_id.strip())

    known = set(stage_ids)
    for idx, stage in enumerate(stages):
        if not isinstance(stage, dict) or "needs" not in stage:
            continue
        stage_id = str(stage.get("id") or f"<stage {idx}>")
        for needed in list(stage.get("needs") or []):
            if needed == stage_id:
                raise ValueError(
                    f"analysis.stages[{idx}].needs references its own stage id "
                    f"{stage_id!r}"
                )
            if needed not in known:
                raise ValueError(
                    f"analysis.stages[{idx}].needs references unknown stage id "
                    f"{needed!r}"
                )


def _required_string(x: Any, where: str) -> str:
    if not isinstance(x, str) or not x.strip():
        raise ValueError(f"{where} must be a non-empty string")
    return x.strip()
