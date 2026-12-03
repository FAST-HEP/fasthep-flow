"""Characterisation of `normalize_registry`: the accepted shapes and every error message.

Pinned before the per-section loops were replaced by one table-driven loop, so the
refactor cannot change what a registry author sees.
"""

from __future__ import annotations

import re

import pytest

from hepflow.compiler.normalize_registry import normalize_registry

CASES = [
    ("x", "registry must be a mapping"),
    ({"functions": "x"}, "registry.functions must be a mapping"),
    ({"functions": {"": "a:b"}}, "registry.functions keys must be non-empty strings"),
    ({"functions": {"n": 3}}, "registry.functions['n'] must be 'module:object'"),
    ({"functions": {"n": {}}}, "registry.functions['n'] must be 'module:object'"),
    ({"constants": "x"}, "registry.constants must be a mapping"),
    ({"constants": {"": "a:b"}}, "registry.constants keys must be non-empty strings"),
    ({"constants": {"n": 3}}, "registry.constants['n'] must be 'module:object'"),
    ({"constants": {"n": {}}}, "registry.constants['n'] must be 'module:object'"),
    ({"sinks": "x"}, "registry.sinks must be a mapping"),
    ({"sinks": {"": "a:b"}}, "registry.sinks keys must be non-empty strings"),
    (
        {"sinks": {"n": 3}},
        "registry.sinks['n'] must be a mapping with 'spec' and 'impl'",
    ),
    ({"sinks": {"n": {}}}, "registry.sinks['n'].spec must be 'module:object'"),
    ({"sources": "x"}, "registry.sources must be a mapping"),
    ({"sources": {"": "a:b"}}, "registry.sources keys must be non-empty strings"),
    (
        {"sources": {"n": 3}},
        "registry.sources['n'] must be a mapping with 'spec' and 'impl'",
    ),
    ({"sources": {"n": {}}}, "registry.sources['n'].spec must be 'module:object'"),
    ({"transforms": "x"}, "registry.transforms must be a mapping"),
    ({"transforms": {"": "a:b"}}, "registry.transforms keys must be non-empty strings"),
    (
        {"transforms": {"n": 3}},
        "registry.transforms['n'] must be a mapping with 'spec' and 'impl'",
    ),
    (
        {"transforms": {"n": {}}},
        "registry.transforms['n'].spec must be 'module:object'",
    ),
    ({"observers": "x"}, "registry.observers must be a mapping"),
    ({"observers": {"": "a:b"}}, "registry.observers keys must be non-empty strings"),
    (
        {"observers": {"n": 3}},
        "registry.observers['n'] must be a mapping with 'spec' and 'impl'",
    ),
    ({"observers": {"n": {}}}, "registry.observers['n'].spec must be 'module:object'"),
    ({"render": "x"}, "registry.render must be a mapping"),
    ({"render": {"": "a:b"}}, "registry.render keys must be non-empty strings"),
    (
        {"render": {"n": 3}},
        "registry.render['n'] must be a mapping with 'spec' and 'impl'",
    ),
    ({"render": {"n": {}}}, "registry.render['n'].spec must be 'module:object'"),
    ({"hooks": "x"}, "registry.hooks must be a mapping"),
    ({"hooks": {"": "a:b"}}, "registry.hooks keys must be non-empty strings"),
    (
        {"hooks": {"n": 3}},
        "registry.hooks['n'] must be a mapping with 'spec' and 'impl'",
    ),
    ({"hooks": {"n": {}}}, "registry.hooks['n'].spec must be 'module:object'"),
    ({"backends": "x"}, "registry.backends must be a mapping"),
    ({"backends": {"": "a:b"}}, "registry.backends keys must be non-empty strings"),
    ({"backends": {"n": 3}}, "registry.backends['n'] must be a mapping with 'impl'"),
    ({"backends": {"n": {}}}, "registry.backends['n'].impl must be 'module:object'"),
    ({"compile_hooks": "x"}, "registry.compile_hooks must be a mapping"),
    (
        {"compile_hooks": {"": "a:b"}},
        "registry.compile_hooks keys must be non-empty strings",
    ),
    (
        {"compile_hooks": {"n": 3}},
        "registry.compile_hooks['n'] must be a mapping with 'impl'",
    ),
    (
        {"compile_hooks": {"n": {}}},
        "registry.compile_hooks['n'].impl must be 'module:object'",
    ),
    ({"progress_sinks": "x"}, "registry.progress_sinks must be a mapping"),
    (
        {"progress_sinks": {"": "a:b"}},
        "registry.progress_sinks keys must be non-empty strings",
    ),
    (
        {"progress_sinks": {"n": 3}},
        "registry.progress_sinks['n'] must be a mapping with 'impl'",
    ),
    (
        {"progress_sinks": {"n": {}}},
        "registry.progress_sinks['n'].impl must be 'module:object'",
    ),
    ({"report_templates": "x"}, "registry.report_templates must be a mapping"),
    (
        {"report_templates": {"": "a:b"}},
        "registry.report_templates keys must be non-empty strings",
    ),
    (
        {"report_templates": {"n": 3}},
        "registry.report_templates['n'] must be a mapping",
    ),
    (
        {"report_templates": {"n": {}}},
        "registry.report_templates['n'].path must be a non-empty string",
    ),
    ({"resource_kinds": "x"}, "registry.resource_kinds must be a mapping"),
    (
        {"resource_kinds": {"": "a:b"}},
        "registry.resource_kinds keys must be non-empty strings",
    ),
    ({"resource_kinds": {"n": 3}}, "registry.resource_kinds['n'] must be a mapping"),
    (
        {"resource_kinds": {"n": {}}},
        "registry.resource_kinds['n'].path_fields must be a list of strings",
    ),
    (
        {"functions": {"n": "nocolon"}},
        "registry.functions['n'] must be 'module:object'",
    ),
    ({"functions": {"n": "a:b"}}, "OK"),
    (
        {"constants": {"n": "nocolon"}},
        "registry.constants['n'] must be 'module:object'",
    ),
    ({"constants": {"n": "a:b"}}, "OK"),
    (
        {"sinks": {"n": {"spec": "a:b"}}},
        "registry.sinks['n'].impl must be 'module:object'",
    ),
    (
        {"sinks": {"n": {"spec": "ab", "impl": "a:b"}}},
        "registry.sinks['n'].spec must be 'module:object'",
    ),
    ({"sinks": {"n": {"impl": "a:b", "spec": "a:b"}}}, "OK"),
    (
        {"sinks": {"n": {"spec": "a:b", "impl": "ab"}}},
        "registry.sinks['n'].impl must be 'module:object'",
    ),
    (
        {"sources": {"n": {"spec": "a:b"}}},
        "registry.sources['n'].impl must be 'module:object'",
    ),
    (
        {"sources": {"n": {"spec": "ab", "impl": "a:b"}}},
        "registry.sources['n'].spec must be 'module:object'",
    ),
    ({"sources": {"n": {"impl": "a:b", "spec": "a:b"}}}, "OK"),
    (
        {"sources": {"n": {"spec": "a:b", "impl": "ab"}}},
        "registry.sources['n'].impl must be 'module:object'",
    ),
    (
        {"transforms": {"n": {"spec": "a:b"}}},
        "registry.transforms['n'].impl must be 'module:object'",
    ),
    (
        {"transforms": {"n": {"spec": "ab", "impl": "a:b"}}},
        "registry.transforms['n'].spec must be 'module:object'",
    ),
    ({"transforms": {"n": {"impl": "a:b", "spec": "a:b"}}}, "OK"),
    (
        {"transforms": {"n": {"spec": "a:b", "impl": "ab"}}},
        "registry.transforms['n'].impl must be 'module:object'",
    ),
    (
        {"observers": {"n": {"spec": "a:b"}}},
        "registry.observers['n'].impl must be 'module:object'",
    ),
    (
        {"observers": {"n": {"spec": "ab", "impl": "a:b"}}},
        "registry.observers['n'].spec must be 'module:object'",
    ),
    ({"observers": {"n": {"impl": "a:b", "spec": "a:b"}}}, "OK"),
    (
        {"observers": {"n": {"spec": "a:b", "impl": "ab"}}},
        "registry.observers['n'].impl must be 'module:object'",
    ),
    (
        {"render": {"n": {"spec": "a:b"}}},
        "registry.render['n'].impl must be 'module:object'",
    ),
    (
        {"render": {"n": {"spec": "ab", "impl": "a:b"}}},
        "registry.render['n'].spec must be 'module:object'",
    ),
    ({"render": {"n": {"impl": "a:b", "spec": "a:b"}}}, "OK"),
    (
        {"render": {"n": {"spec": "a:b", "impl": "ab"}}},
        "registry.render['n'].impl must be 'module:object'",
    ),
    (
        {"hooks": {"n": {"spec": "a:b"}}},
        "registry.hooks['n'].impl must be 'module:object'",
    ),
    (
        {"hooks": {"n": {"spec": "ab", "impl": "a:b"}}},
        "registry.hooks['n'].spec must be 'module:object'",
    ),
    ({"hooks": {"n": {"impl": "a:b", "spec": "a:b"}}}, "OK"),
    (
        {"hooks": {"n": {"spec": "a:b", "impl": "ab"}}},
        "registry.hooks['n'].impl must be 'module:object'",
    ),
    (
        {"progress_sinks": {"n": {}}},
        "registry.progress_sinks['n'].impl must be 'module:object'",
    ),
    (
        {"progress_sinks": {"n": {"impl": "ab"}}},
        "registry.progress_sinks['n'].impl must be 'module:object'",
    ),
    ({"progress_sinks": {"n": {"impl": "a:b"}}}, "OK"),
    ({"compile_hooks": {"n": {"enabled": False}}}, "OK"),
    (
        {"compile_hooks": {"n": {}}},
        "registry.compile_hooks['n'].impl must be 'module:object'",
    ),
    (
        {"compile_hooks": {"n": {"impl": "a:b"}}},
        "registry.compile_hooks['n'].spec must be 'module:object'",
    ),
    ({"compile_hooks": {"n": {"impl": "a:b", "kind": "parameter"}}}, "OK"),
    (
        {"compile_hooks": {"n": {"impl": "a:b", "spec": "x"}}},
        "registry.compile_hooks['n'].spec must be 'module:object'",
    ),
    (
        {"resource_kinds": {"n": {}}},
        "registry.resource_kinds['n'].path_fields must be a list of strings",
    ),
    ({"resource_kinds": {"n": {"path_fields": ["a", " b "]}}}, "OK"),
    (
        {"resource_kinds": {"n": {"path_fields": [" "]}}},
        "registry.resource_kinds['n'].path_fields must be a list of strings",
    ),
    (
        {"resource_kinds": {"n": {"path_fields": "a"}}},
        "registry.resource_kinds['n'].path_fields must be a list of strings",
    ),
    (
        {"report_templates": {"n": {}}},
        "registry.report_templates['n'].path must be a non-empty string",
    ),
    (
        {"report_templates": {"n": {"path": " "}}},
        "registry.report_templates['n'].path must be a non-empty string",
    ),
    ({"report_templates": {"n": {"path": "p"}}}, "OK"),
    ({"backends": {"n": {}}}, "registry.backends['n'].impl must be 'module:object'"),
    (
        {"backends": {"n": {"impl": "ab"}}},
        "registry.backends['n'].impl must be 'module:object'",
    ),
    ({"backends": {"n": {"impl": "a:b"}}}, "OK"),
    (
        {"backends": {"n": {"impl": "a:b", "spec": "ab"}}},
        "registry.backends['n'].spec must be 'module:object'",
    ),
    ({"backends": {"n": {"impl": "a:b", "spec": "a:b"}}}, "OK"),
    (None, "OK"),
    ({}, "OK"),
    ({"extra": 1}, "OK"),
]


@pytest.mark.parametrize(("raw", "expected"), CASES)
def test_normalize_registry_accepts_or_names_the_problem(raw, expected):
    if expected == "OK":
        normalize_registry(raw)
        return
    with pytest.raises(ValueError, match=r"\A" + re.escape(expected) + r"\Z"):
        normalize_registry(raw)


def test_normalize_registry_returns_every_section_as_copies():
    raw = {
        "functions": {"f": "a:b"},
        "sinks": {"s": {"spec": "a:b", "impl": "a:b", "x": 1}},
        "resource_kinds": {"n": {"path_fields": ["a", " b "]}},
    }
    out = normalize_registry(raw)
    assert list(out) == [
        "functions",
        "constants",
        "sinks",
        "sources",
        "transforms",
        "observers",
        "backends",
        "hooks",
        "compile_hooks",
        "render",
        "progress_sinks",
        "report_templates",
        "resource_kinds",
    ]
    assert out["sinks"] == {"s": {"spec": "a:b", "impl": "a:b", "x": 1}}
    assert out["sinks"]["s"] is not raw["sinks"]["s"]
    assert out["resource_kinds"]["n"]["path_fields"] == ["a", "b"]
