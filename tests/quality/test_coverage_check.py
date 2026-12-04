from __future__ import annotations

import importlib.util
import json
from pathlib import Path
from typing import Any

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "scripts/quality/coverage_check.py"
spec = importlib.util.spec_from_file_location("coverage_check", SCRIPT)
assert spec is not None
assert spec.loader is not None
coverage_check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(coverage_check)


def report(total: float, **files: tuple[float, int]) -> dict[str, Any]:
    """A ``coverage json`` report: ``files`` maps a path to (percent, missed lines)."""
    return {
        "totals": {
            "percent_covered": total,
            "percent_statements_covered": total,
            "percent_branches_covered": total,
        },
        "files": {
            path: {"summary": {"percent_covered": percent, "missing_lines": missed}}
            for path, (percent, missed) in files.items()
        },
    }


def test_summarise_keeps_total_and_per_file_numbers() -> None:
    found = coverage_check.summarise(report(90.123, **{"a.py": (80.0, 4)}))

    assert found["total"] == {"percent": 90.12, "lines": 90.12, "branches": 90.12}
    assert found["files"] == {"a.py": {"percent": 80.0, "missed": 4}}


@pytest.mark.parametrize(
    ("total", "failing"),
    [(89.95, False), (89.85, True), (92.0, False)],
    ids=["within tolerance", "total fell", "total rose"],
)
def test_total_may_fall_by_the_tolerance_only(total: float, failing: bool) -> None:
    saved = coverage_check.summarise(report(90.0))
    found = coverage_check.summarise(report(total))

    assert bool(coverage_check.regressions(found, saved)) is failing


@pytest.mark.parametrize(
    ("now", "failing"),
    [
        ((70.0, 20), True),  # percentage fell and many lines newly missed
        ((79.8, 21), False),  # percentage within tolerance
        ((70.0, 12), False),  # fell, but only two lines newly missed
        ((95.0, 2), False),  # improved
    ],
    ids=["fell with new misses", "within tolerance", "few new misses", "improved"],
)
def test_file_fails_only_when_it_lost_coverage_and_gained_misses(
    now: tuple[float, int], failing: bool
) -> None:
    saved = coverage_check.summarise(report(90.0, **{"a.py": (80.0, 10)}))
    found = coverage_check.summarise(report(90.0, **{"a.py": now}))

    assert bool(coverage_check.regressions(found, saved)) is failing


def test_new_and_removed_files_are_not_compared() -> None:
    saved = coverage_check.summarise(report(90.0, **{"old.py": (90.0, 1)}))
    found = coverage_check.summarise(report(90.0, **{"new.py": (0.0, 500)}))

    assert coverage_check.regressions(found, saved) == []


def test_update_refuses_a_fall_without_allow_drop(tmp_path: Path) -> None:
    baseline = tmp_path / "baseline.json"
    current = tmp_path / "coverage.json"
    current.write_text(json.dumps(report(90.0)))
    assert (
        coverage_check.main([str(current), "--baseline", str(baseline), "--update"])
        == 0
    )

    current.write_text(json.dumps(report(80.0)))
    args = [str(current), "--baseline", str(baseline), "--update"]
    assert coverage_check.main(args) == 1
    assert json.loads(baseline.read_text())["total"]["percent"] == 90.0
    assert coverage_check.main([*args, "--allow-drop"]) == 0
    assert json.loads(baseline.read_text())["total"]["percent"] == 80.0


def test_step_summary_is_written_when_the_variable_is_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    current = tmp_path / "coverage.json"
    current.write_text(json.dumps(report(85.0, **{"a.py": (85.0, 3)})))
    summary = tmp_path / "summary.md"
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(summary))

    status = coverage_check.main(
        [str(current), "--baseline", str(tmp_path / "missing.json")]
    )

    assert status == 0
    text = summary.read_text()
    assert "### Coverage of `src`" in text
    assert "85.00%" in text
    assert "`a.py`" in text
