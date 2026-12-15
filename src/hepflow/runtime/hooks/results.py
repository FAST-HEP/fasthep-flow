"""Per-partition hook results: the part of ``results()`` one partition added, and its merge.

A hook's ``results()`` accumulates over the run. To keep a partition's share with the
partition (flow#160), the manager takes a snapshot before the partition runs and stores the
difference after it. Lists grow at the end, dicts gain or change keys, other values are
replaced. Merging a stored share applies the same rules in the other direction, so the
run summary of a restart equals the summary of an uninterrupted run, up to the order of
list entries (restored shares come after the entries of partitions that ran).
"""

from __future__ import annotations

import copy
from typing import Any


def results_delta(before: dict[str, Any], after: dict[str, Any]) -> dict[str, Any]:
    """What ``after`` holds beyond ``before``."""
    delta: dict[str, Any] = {}
    for key, value in after.items():
        old = before.get(key)
        if value == old:
            continue
        if isinstance(value, list) and isinstance(old, list):
            if value[: len(old)] == old:
                delta[key] = copy.deepcopy(value[len(old) :])
            else:
                delta[key] = copy.deepcopy(value)
        elif isinstance(value, dict) and isinstance(old, dict):
            delta[key] = results_delta(old, value)
        else:
            delta[key] = copy.deepcopy(value)
    return delta


def merge_results(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    """``base`` with the share ``extra`` applied; neither argument is changed."""
    merged = copy.deepcopy(base)
    for key, value in extra.items():
        old = merged.get(key)
        if isinstance(value, list) and isinstance(old, list):
            merged[key] = [*old, *copy.deepcopy(value)]
        elif isinstance(value, dict) and isinstance(old, dict):
            merged[key] = merge_results(old, value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged
