"""The spec-key reference lists every top-level key a component spec can carry."""

from __future__ import annotations

import re
from dataclasses import fields
from pathlib import Path

from hepflow.model.component_spec import RuntimeComponentSpec

PAGE = Path(__file__).resolve().parents[2] / "docs" / "reference" / "spec-keys.md"
EXTRA_KEYS = {"execution"}  # read from the raw mapping, not a dataclass field


def _top_level_keys() -> set[str]:
    section = PAGE.read_text().split("## Top-level keys", 1)[1].split("\n## ", 1)[0]
    return set(re.findall(r"^\| `([a-z_]+)` \|", section, flags=re.MULTILINE))


def test_reference_lists_exactly_the_spec_keys() -> None:
    expected = {item.name for item in fields(RuntimeComponentSpec)} | EXTRA_KEYS
    assert _top_level_keys() == expected
