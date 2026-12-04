"""Coverage ratchet: coverage of ``src`` may rise, never fall; today's numbers are the baseline.

Reads the JSON report of ``coverage json`` (``pixi run coverage`` writes ``build/coverage.json``) and
compares it with ``coverage-baseline.json``:

* the total (lines and branches together) fails when it falls by more than ``TOTAL_TOLERANCE``;
* a file fails when it has more than ``FILE_MISSED_GROWTH`` newly missed lines or branches and its
  percentage fell by more than ``FILE_TOLERANCE``. A file with no baseline entry (new or moved) is
  not compared; the total still counts it.

``--update`` rewrites the baseline and refuses a fall unless ``--allow-drop`` is given, which is a
human decision made in review. When ``GITHUB_STEP_SUMMARY`` is set, a table is appended to it.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BASELINE = Path(__file__).with_name("coverage-baseline.json")
REPORT = ROOT / "build" / "coverage.json"
TOTAL_TOLERANCE = 0.1
FILE_TOLERANCE = 0.5
FILE_MISSED_GROWTH = 3


def summarise(report: dict) -> dict:
    """The numbers the baseline keeps: the total and, per file, the percentage and missed count."""
    totals = report["totals"]
    files = {
        path: {
            "percent": round(data["summary"]["percent_covered"], 2),
            "missed": data["summary"]["missing_lines"]
            + data["summary"].get("missing_branches", 0),
        }
        for path, data in sorted(report["files"].items())
    }
    return {
        "total": {
            "percent": round(totals["percent_covered"], 2),
            "lines": round(totals["percent_statements_covered"], 2),
            "branches": round(totals.get("percent_branches_covered", 0.0), 2),
        },
        "files": files,
    }


def regressions(found: dict, saved: dict) -> list[str]:
    """Lines describing what fell below the baseline; empty when nothing did."""
    bad: list[str] = []
    old_total = saved.get("total", {}).get("percent")
    new_total = found["total"]["percent"]
    if old_total is not None and new_total < old_total - TOTAL_TOLERANCE:
        bad.append(f"total {new_total:.2f}% < baseline {old_total:.2f}%")
    for path, now in found["files"].items():
        before = saved.get("files", {}).get(path)
        if before is None:
            continue
        if (
            now["missed"] > before["missed"] + FILE_MISSED_GROWTH
            and now["percent"] < before["percent"] - FILE_TOLERANCE
        ):
            bad.append(
                f"{path} {now['percent']:.2f}% < baseline {before['percent']:.2f}% "
                f"(missed {before['missed']} -> {now['missed']})"
            )
    return bad


def markdown(found: dict, saved: dict, bad: list[str]) -> str:
    total, old = found["total"], saved.get("total", {})

    def row(label: str, key: str) -> str:
        was = old.get(key)
        delta = f"{total[key] - was:+.2f}" if was is not None else "new"
        return f"| {label} | {total[key]:.2f}% | {was if was is not None else '-'} | {delta} |"

    lines = [
        "### Coverage of `src`",
        "",
        "| | now | baseline | change |",
        "|---|---|---|---|",
        row("lines and branches", "percent"),
        row("lines", "lines"),
        row("branches", "branches"),
        "",
    ]
    if bad:
        lines += ["**Below the baseline:**", "", *[f"- {item}" for item in bad], ""]
    else:
        lines += ["Not below the baseline.", ""]
    lowest = sorted(found["files"].items(), key=lambda item: item[1]["percent"])[:10]
    lines += ["<details><summary>Ten least covered files</summary>", ""]
    lines += ["| file | covered | missed |", "|---|---|---|"]
    lines += [
        f"| `{path}` | {data['percent']:.1f}% | {data['missed']} |"
        for path, data in lowest
    ]
    lines += ["", "</details>", ""]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("report", nargs="?", type=Path, default=REPORT)
    parser.add_argument("--baseline", type=Path, default=BASELINE)
    parser.add_argument(
        "--update", action="store_true", help="rewrite the baseline (refuses a fall)"
    )
    parser.add_argument(
        "--allow-drop", action="store_true", help="with --update: accept a fall"
    )
    args = parser.parse_args(argv)
    found = summarise(json.loads(args.report.read_text()))
    saved = json.loads(args.baseline.read_text()) if args.baseline.exists() else {}
    bad = regressions(found, saved)
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(markdown(found, saved, bad))
    total = found["total"]
    if args.update:
        if bad and not args.allow_drop:
            print("coverage: refusing to lower the baseline:")
            print("\n".join(f"  {line}" for line in bad))
            return 1
        args.baseline.write_text(json.dumps(found, indent=2, sort_keys=True) + "\n")
        print(f"coverage: baseline now {total['percent']:.2f}%")
        return 0
    if bad:
        print(f"coverage: {len(bad)} below the baseline:")
        print("\n".join(f"  {line}" for line in bad))
        return 1
    was = saved.get("total", {}).get("percent")
    print(
        f"coverage: ok ({total['percent']:.2f}%, lines {total['lines']:.2f}%, "
        f"branches {total['branches']:.2f}%"
        + (f"; baseline {was:.2f}%)" if was is not None else "; no baseline)")
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
