"""Where a branch a node asks for is read from: aliases of projected fields and leaf sources.

A required branch may be an alias a ``project_fields`` node defined, or a prefixed name of a
joined stream. These helpers resolve a name to the branch a source has to read and route each
required branch to the leaf source that owns it.
"""

from __future__ import annotations

from collections import defaultdict

from hepflow.model.plan import ExecutionPlan


def primary_stream_id(plan: ExecutionPlan) -> str:
    for node in plan.nodes:
        if node.role == "source":
            return node.source_name
    return "events"


def stream_aliases(plan: ExecutionPlan) -> dict[str, dict[str, str]]:
    aliases: dict[str, dict[str, str]] = defaultdict(dict)
    for node in plan.nodes:
        if node.impl != "hep.project_fields":
            continue
        stream_id = str(node.params.get("stream_id") or primary_stream_id(plan))
        raw_aliases = node.params.get("aliases") or {}
        if not isinstance(raw_aliases, dict):
            continue
        for alias, branch in raw_aliases.items():
            if isinstance(alias, str) and isinstance(branch, str):
                aliases[stream_id][alias] = branch
    return {stream_id: dict(items) for stream_id, items in aliases.items()}


def resolve_required_branch(
    column: str,
    *,
    stream_id: str,
    aliases_by_stream: dict[str, dict[str, str]],
) -> str:
    return aliases_by_stream.get(stream_id, {}).get(column, column)


def route_required_branches_to_leaf_sources(
    plan: ExecutionPlan,
    required_branches: dict[str, set[str]],
) -> dict[str, set[str]]:
    join_routes = _join_prefix_routes(plan)
    if not join_routes:
        return required_branches

    routed: dict[str, set[str]] = defaultdict(set)
    for stream_id, branches in required_branches.items():
        prefix_to_source = join_routes.get(stream_id)
        if not prefix_to_source:
            routed[stream_id].update(branches)
            continue

        for branch in branches:
            if "." not in branch:
                routed[stream_id].add(branch)
                continue
            prefix, leaf_branch = branch.split(".", 1)
            source_name = prefix_to_source.get(prefix)
            if source_name is None:
                routed[stream_id].add(branch)
                continue
            routed[source_name].add(leaf_branch)

    return dict(routed)


def _join_prefix_routes(plan: ExecutionPlan) -> dict[str, dict[str, str]]:
    routes: dict[str, dict[str, str]] = {}
    for node in plan.nodes:
        if node.impl != "hep.zip_join":
            continue
        stream_id = node.id.removeprefix("join.")
        prefix_to_source: dict[str, str] = {}
        for item in list(node.params.get("inputs") or []):
            if not isinstance(item, dict):
                continue
            source_name = item.get("name") or item.get("source")
            prefix = item.get("prefix")
            if isinstance(source_name, str) and isinstance(prefix, str):
                prefix_to_source[prefix] = source_name
        if prefix_to_source:
            routes[stream_id] = prefix_to_source
    return routes
