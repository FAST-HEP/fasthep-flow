from __future__ import annotations

import copy
from typing import Any

from hypothesis import given
from hypothesis import strategies as st
from tests.strategies import plan_docs

from hepflow.compiler.plan_diff import diff_plans


@given(plan=plan_docs())
def test_a_plan_equals_itself_and_is_not_modified(plan: dict[str, Any]) -> None:
    before = copy.deepcopy(plan)

    report = diff_plans(plan, copy.deepcopy(plan))

    assert report.equal
    assert plan == before


@given(plan=plan_docs(), data=st.data())
def test_node_order_is_no_difference(plan: dict[str, Any], data: st.DataObject) -> None:
    reordered = {**plan, "nodes": data.draw(st.permutations(plan["nodes"]))}

    assert diff_plans(plan, reordered).semantically_equal


@given(old=plan_docs(), new=plan_docs())
def test_swapping_the_plans_mirrors_added_and_removed(
    old: dict[str, Any], new: dict[str, Any]
) -> None:
    forward = diff_plans(old, new).counts()["kinds"]
    backward = diff_plans(new, old).counts()["kinds"]

    assert forward["added"] == backward["removed"]
    assert forward["removed"] == backward["added"]
    assert forward["changed"] == backward["changed"]
