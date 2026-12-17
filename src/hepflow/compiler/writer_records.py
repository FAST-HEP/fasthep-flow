"""What each writer sink writes, recorded in the plan as ``data_flow["writers"]``.

The record is explicit plan data: tools that compare a producer workflow with its consumers read it
and need neither the inference nor the path rules. A writer is a sink node with a ``path`` parameter.
"""

from __future__ import annotations

from typing import Any

from hepflow.compiler.output_claims import writer_claim
from hepflow.compiler.stream_flow import is_glob_pattern
from hepflow.model.plan import ExecutionPlan
from hepflow.registry.node_specs import component_spec_for_node


def writer_records(plan: ExecutionPlan) -> dict[str, dict[str, Any]]:
    """
    One record per writer, keyed by node id.

    ``claim`` is the file path pattern the writer writes (see ``writer_claim``); ``table`` the
    table name when the writer has one; ``fields`` the literal field names it writes and
    ``patterns`` the names with ``*``, ``?`` or ``[`` that the plan cannot list; ``generated``
    the templates of the names the writer generates itself (see ``generated_fields``).
    ``fields_by_dataset`` lists the fields of the datasets that differ from ``fields``.
    """
    flow = plan.data_flow
    by_node = flow.get("input_fields_by_node") or {}
    by_dataset = flow.get("input_fields_by_dataset") or {}
    records: dict[str, dict[str, Any]] = {}
    for node in plan.nodes:
        claim = writer_claim(node)
        if claim is None:
            continue
        keep = node.params.get("keep")
        names = _names(keep if keep is not None else by_node.get(node.id, []))
        table = node.params.get("tree")
        record: dict[str, Any] = {
            "claim": claim,
            "table": str(table) if table else None,
            "fields": sorted(n for n in names if not is_glob_pattern(n)),
            "patterns": sorted(n for n in names if is_glob_pattern(n)),
            "generated": generated_fields(node, plan.registry),
        }
        if keep is None:
            differing = {
                dataset: sorted(
                    n for n in _names(fields.get(node.id, [])) if not is_glob_pattern(n)
                )
                for dataset, fields in sorted(by_dataset.items())
            }
            record["fields_by_dataset"] = {
                dataset: fields
                for dataset, fields in differing.items()
                if fields != record["fields"]
            }
        records[node.id] = record
    return records


def generated_fields(node: Any, registry: dict[str, Any] | None) -> list[str]:
    """
    The templates of the names ``node``'s component generates besides the fields it is given.

    A component spec declares them as ``provides: {generated_fields: [{template: "n{field}"}]}``.
    ``{field}`` stands for any written field, ``{collection}`` for the part of a field name before
    its last ``_`` (``Muon`` for ``Muon_pt``). A rule with ``when: {params.<name>: <value>}``
    applies only when every listed parameter has that value.
    """
    spec = component_spec_for_node(node, registry)
    rules = (spec.provides if spec else {}).get("generated_fields") or []
    templates: list[str] = []
    for rule in rules:
        when = rule.get("when") or {}
        if all(
            node.params.get(str(ref).removeprefix("params.")) == value
            for ref, value in when.items()
        ):
            templates.append(str(rule["template"]))
    return templates


def _names(value: Any) -> set[str]:
    return {str(name) for name in value or [] if isinstance(name, str)}
