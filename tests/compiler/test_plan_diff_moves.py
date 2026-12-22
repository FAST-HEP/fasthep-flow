from __future__ import annotations

import copy
import hashlib
import json
from typing import Any

import pytest

from hepflow.compiler.plan_diff import diff_plans
from hepflow.compiler.plan_diff.model import (
    DiffKind,
    DiffSection,
    Key,
    PlanDiffReport,
    Selector,
    render_location,
)

P = DiffSection.PROVENANCE
SHA = hashlib.sha256(b"x").hexdigest()
SHA2 = hashlib.sha256(b"y").hexdigest()


def _row(declared: str, sha: Any = SHA, role: str = "workflow", **extra: Any) -> dict:
    row = {
        "role": role,
        "declared": declared,
        "resolved": f"/a/proj/{declared}",
        "origin": "root",
        "sha256": sha,
        "size": 1,
        "note": None,
    }
    row.update(extra)
    return row


def _plan_doc_with_inputs(
    rows: list[dict[str, Any]], root: str = "/a/proj"
) -> dict[str, Any]:
    return {
        "context": {"project_root": root, "workflow_path": f"{root}/wf.yaml"},
        "nodes": [],
        "provenance": {"root": root, "inputs": rows},
    }


def _diff(old_rows: list[dict], new_rows: list[dict]) -> PlanDiffReport:
    return diff_plans(_plan_doc_with_inputs(old_rows), _plan_doc_with_inputs(new_rows))


def test_unique_equal_hash_relocation_is_one_moved_entry() -> None:
    report = _diff([_row("skim/legacy/x.yaml")], [_row("skim/productions/x.yaml")])
    (entry,) = report.entries
    assert (entry.section, entry.kind) == (P, DiffKind.MOVED)
    assert not report.equal
    assert report.semantically_equal


def test_moved_entry_carries_raw_rows_identity_and_displays() -> None:
    old = _row("skim/legacy/x.yaml")
    new = _row("skim/productions/x.yaml")
    (entry,) = _diff([old], [new]).entries
    assert (entry.old, entry.new) == (old, new)
    assert entry.identity == {"role": "workflow", "sha256": SHA}
    assert entry.old_present
    assert entry.new_present
    assert entry.old_display["declared"] == {
        "value": "skim/legacy/x.yaml",
        "label": "relative",
    }
    assert entry.new_display["resolved"] == {
        "value": "skim/productions/x.yaml",
        "label": "relative",
    }
    assert entry.rendered_location.startswith("provenance.inputs[role='workflow'")


def test_changed_size_prevents_a_move_and_leaves_added_and_removed() -> None:
    report = _diff([_row("a.yaml")], [_row("b.yaml", size=2)])
    assert sorted(e.kind.value for e in report.entries) == ["added", "removed"]


def test_changed_note_prevents_a_move() -> None:
    report = _diff([_row("a.yaml")], [_row("b.yaml", note="changed")])
    assert DiffKind.MOVED not in [e.kind for e in report.entries]


def test_changed_role_prevents_a_move() -> None:
    report = _diff([_row("a.yaml")], [_row("b.yaml", role="other")])
    assert sorted(e.kind.value for e in report.entries) == ["added", "removed"]


def test_ambiguous_hashes_are_not_guessed() -> None:
    two_old = _diff([_row("a.yaml"), _row("b.yaml")], [_row("c.yaml")])
    assert DiffKind.MOVED not in [e.kind for e in two_old.entries]
    assert len(two_old.entries) == 3
    two_new = _diff([_row("a.yaml")], [_row("b.yaml"), _row("c.yaml")])
    assert DiffKind.MOVED not in [e.kind for e in two_new.entries]
    assert len(two_new.entries) == 3


def test_a_row_matched_by_identity_with_the_same_digest_makes_a_move_ambiguous() -> (
    None
):
    old = [_row("a.yaml"), _row("b.yaml")]
    new = [_row("b.yaml"), _row("c.yaml")]
    report = _diff(old, new)
    assert DiffKind.MOVED not in [e.kind for e in report.entries]
    assert sorted(e.kind.value for e in report.entries) == ["added", "removed"]


def test_a_conflicting_list_skips_moves_and_falls_back_to_alignment() -> None:
    old = [_row("a.yaml"), _row("a.yaml", sha=SHA2)]
    new = [_row("b.yaml"), _row("a.yaml", sha=SHA2), _row("a.yaml", size=2)]
    report = _diff(old, new)
    kinds = {e.kind for e in report.entries}
    assert DiffKind.IDENTITY_CONFLICT in kinds
    assert DiffKind.MOVED not in kinds
    assert all(
        e.fallback for e in report.entries if e.kind is not DiffKind.IDENTITY_CONFLICT
    )


@pytest.mark.parametrize(
    "bad",
    [None, "abc", SHA[:63], SHA.upper(), SHA[:-1] + "g", 12345, "x" * 64],
)
def test_missing_or_malformed_hash_prevents_a_move(bad: Any) -> None:
    report = _diff([_row("a.yaml", sha=bad)], [_row("b.yaml", sha=bad)])
    assert DiffKind.MOVED not in [e.kind for e in report.entries]
    absent_old = _row("a.yaml")
    del absent_old["sha256"]
    absent_new = _row("b.yaml")
    del absent_new["sha256"]
    report = _diff([absent_old], [absent_new])
    assert DiffKind.MOVED not in [e.kind for e in report.entries]


def test_same_identity_changed_resolved_is_a_leaf_change_not_a_move() -> None:
    old = _row("a.yaml")
    new = _row("a.yaml", resolved="/b/proj/a.yaml")
    (entry,) = _diff([old], [new]).entries
    assert entry.kind is DiffKind.CHANGED
    assert entry.rendered_location.endswith(".resolved")


def test_several_independent_moves_are_each_reported() -> None:
    old = [
        _row(f"old/{n}.yaml", sha=hashlib.sha256(n.encode()).hexdigest()) for n in "abc"
    ]
    new = [
        _row(f"new/{n}.yaml", sha=hashlib.sha256(n.encode()).hexdigest()) for n in "abc"
    ]
    report = _diff(old, new)
    assert [e.kind for e in report.entries] == [DiffKind.MOVED] * 3


def test_unmatched_row_without_a_partner_stays_added() -> None:
    report = _diff([_row("a.yaml")], [_row("a.yaml"), _row("b.yaml", sha=SHA2)])
    (entry,) = report.entries
    assert entry.kind is DiffKind.ADDED


def test_motivating_relocation_is_provenance_only() -> None:
    old = _plan_doc_with_inputs(
        [_row("skim/legacy/Run3/x.yaml"), _row("data/cfg.json", role="param:S.p")],
        root="/a/chip",
    )
    new = _plan_doc_with_inputs(
        [_row("skim/productions/x.yaml"), _row("data/cfg.json", role="param:S.p")],
        root="/b/chip",
    )
    for plan, root in ((old, "/a/chip"), (new, "/b/chip")):
        for row in plan["provenance"]["inputs"]:
            row["resolved"] = f"{root}/{row['declared']}"
        plan["nodes"] = [
            {
                "id": "n",
                "meta": {
                    "param_hooks": {
                        "p": [{"hook": "h", "resolved_path": f"{root}/s.yaml"}]
                    }
                },
            }
        ]
    report = diff_plans(old, new)
    assert report.semantically_equal
    assert not report.equal
    assert {e.section for e in report.entries} == {P}
    assert {e.kind for e in report.entries} <= {DiffKind.CHANGED, DiffKind.MOVED}
    assert sum(e.kind is DiffKind.MOVED for e in report.entries) == 1


def test_moved_roundtrips_through_to_dict() -> None:
    report = _diff([_row("a.yaml")], [_row("b.yaml")])
    data = report.to_dict()
    json.dumps(data, sort_keys=True)
    (entry,) = data["entries"]
    assert entry["kind"] == "moved"
    assert "old_display" in entry
    assert "new_display" in entry
    assert data["counts"]["kinds"]["moved"] == 1


def test_moves_do_not_mutate_the_plans() -> None:
    old, new = (
        _plan_doc_with_inputs([_row("a.yaml")]),
        _plan_doc_with_inputs([_row("b.yaml")]),
    )
    before = (copy.deepcopy(old), copy.deepcopy(new))
    diff_plans(old, new)
    assert (old, new) == before


def _rows(report: PlanDiffReport, kind: DiffKind) -> list:
    """Entries of ``kind`` at ``provenance.inputs`` (a root change adds other entries)."""
    return [
        e
        for e in report.entries
        if e.kind is kind and e.rendered_location.startswith("provenance.inputs[")
    ]


def test_added_row_selector_is_shown_relative_to_the_new_root() -> None:
    new = [_row("/b/proj/skim/x.yaml", resolved="/b/proj/skim/x.yaml")]

    report = diff_plans(
        _plan_doc_with_inputs([], root="/a/proj"),
        _plan_doc_with_inputs(new, root="/b/proj"),
    )

    (entry,) = _rows(report, DiffKind.ADDED)
    assert entry.rendered_location == (
        "provenance.inputs[role='workflow',declared='skim/x.yaml']"
    )


def test_removed_row_selector_is_shown_relative_to_the_old_root() -> None:
    old = [_row("/a/proj/skim/x.yaml", resolved="/a/proj/skim/x.yaml")]

    report = diff_plans(
        _plan_doc_with_inputs(old, root="/a/proj"),
        _plan_doc_with_inputs([], root="/b/proj"),
    )

    (entry,) = _rows(report, DiffKind.REMOVED)
    assert entry.rendered_location.endswith("declared='skim/x.yaml']")


def test_selector_path_outside_the_root_is_shown_normalised() -> None:
    new = [_row("/elsewhere/./data/../x.yaml", resolved="/elsewhere/x.yaml")]

    (entry,) = diff_plans(_plan_doc_with_inputs([]), _plan_doc_with_inputs(new)).entries

    assert entry.rendered_location.endswith("declared='/elsewhere/x.yaml']")


def test_relative_declared_selector_is_unchanged() -> None:
    (entry,) = diff_plans(
        _plan_doc_with_inputs([]), _plan_doc_with_inputs([_row("skim/x.yaml")])
    ).entries

    assert entry.rendered_location.endswith("declared='skim/x.yaml']")


def test_machine_readable_location_keeps_the_recorded_value() -> None:
    new = [_row("/a/proj/skim/x.yaml")]

    (entry,) = diff_plans(_plan_doc_with_inputs([]), _plan_doc_with_inputs(new)).entries
    data = entry.to_dict()

    assert data["rendered_location"].endswith("declared='skim/x.yaml']")
    assert data["location"][-1] == {
        "selector": {"role": "workflow", "declared": "/a/proj/skim/x.yaml"}
    }
    assert entry.identity is not None
    assert entry.identity["declared"] == "/a/proj/skim/x.yaml"
    assert "location_root" not in data


def test_render_location_without_a_root_shows_recorded_values() -> None:
    location = (
        Key("provenance"),
        Key("inputs"),
        Selector((("role", "workflow"), ("declared", "/a/proj/x.yaml"))),
    )

    assert render_location(location).endswith("declared='/a/proj/x.yaml']")
    assert render_location(location, "/a/proj").endswith("declared='x.yaml']")


def test_non_path_selector_values_are_never_rewritten() -> None:
    location = (Key("nodes"), Selector((("id", "/a/proj/n1"),)))

    assert render_location(location, "/a/proj") == "nodes[id='/a/proj/n1']"
