from __future__ import annotations

import json
import warnings
from pathlib import Path
from typing import Any

import pytest
from tests.builders import modified, modified_stage
from tests.toy_components.compile_hooks import toy_hook_registry, toy_plan

from hepflow.api import compile_workflow_file, list_workflow_partitions, load_plan_file
from hepflow.compiler.compile_hooks import counting_hook_names
from hepflow.compiler.dataset_units import PublishConflict
from hepflow.utils import read_yaml, write_yaml

_COUNTS = {"toy://a0": 5, "toy://a1": 4}


def _hooked_workflow(
    tmp_path: Path,
    toy_workflow: dict[str, Any],
    *,
    hook: dict[str, Any] | None = None,
    alpha: dict[str, Any] | None = None,
    counting: str = "file_counts",
    extra_hooks: list[dict[str, Any]] | None = None,
) -> Path:
    bindings = list(extra_hooks or [])
    if hook is not None:
        bindings.append({"kind": f"toy.{counting}", "params": hook})
    alpha_dataset = {
        "name": "alpha",
        "files": ["toy://a0", "toy://a1"],
        "nevents": 9,
        "group": "mc",
        **(alpha or {}),
    }
    workflow = modified(
        modified_stage(toy_workflow, write=None),
        registry={"hooks": toy_hook_registry()["hooks"]},
        hooks=bindings,
        execution={"partitioning": {"per_dataset": True}},
        data={
            "datasets": [
                # a None override removes the key
                {
                    key: value
                    for key, value in alpha_dataset.items()
                    if value is not None
                },
                {"name": "beta", "files": ["toy://b"], "nevents": 3, "group": "data"},
            ]
        },
    )
    path = tmp_path / "workflow.yaml"
    write_yaml(workflow, path)
    return path


def _unit(out: Path, name: str = "alpha") -> Path:
    return out / "compile" / "datasets" / name


def test_without_a_counting_hook_the_chunk_check_is_unchanged(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(tmp_path, toy_workflow)

    with pytest.raises(ValueError, match="only a dataset-level 'nevents'") as error:
        compile_workflow_file(
            workflow, outdir=tmp_path / "out", dataset="alpha", chunk_size=4
        )

    assert "add_per_file" not in str(error.value)


def test_hook_counts_reach_the_manifest_and_chunk_the_partitions(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": _COUNTS, "add_per_file": True}
    )
    out = tmp_path / "out"

    compile_workflow_file(workflow, outdir=out, dataset="alpha", chunk_size=4)

    manifest = read_yaml(_unit(out) / "manifest.yaml")
    assert manifest["file_nevents"] == [5, 4]
    assert manifest["count_origin"] == ["hook", "hook"]
    assert manifest["counted"] == [True, True]
    plan = load_plan_file(out / "compile" / "plan.yaml", dataset="alpha")
    assert [(p.part, p.start, p.stop) for p in plan.partitions] == [
        ("1", 0, 4),
        ("2", 4, 5),
        ("3", 0, 4),
    ]
    assert read_yaml(_unit(out) / "report.compile.yaml")["partitions"] == 3


def test_a_counting_hook_without_per_file_entries_fails_naming_the_option(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(tmp_path, toy_workflow, hook={"counts": _COUNTS})

    with pytest.raises(ValueError, match=r"toy\.file_counts.*add_per_file"):
        compile_workflow_file(
            workflow, outdir=tmp_path / "out", dataset="alpha", chunk_size=4
        )

    assert not _unit(tmp_path / "out").exists()


def test_uncounted_files_warn_and_suggest_the_hook(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path,
        toy_workflow,
        hook={"counts": {}, "add_per_file": True},
        alpha={"nevents": None},
    )

    with pytest.warns(UserWarning, match=r"no per-file event counts.*toy\.file_counts"):
        compile_workflow_file(
            workflow, outdir=tmp_path / "out", dataset="alpha", chunk_size=4
        )

    manifest = read_yaml(_unit(tmp_path / "out") / "manifest.yaml")
    assert manifest["counted"] == [False, False]


def test_the_hook_sees_only_the_selected_dataset(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": _COUNTS, "add_per_file": True}
    )
    out = tmp_path / "out"

    compile_workflow_file(workflow, outdir=out, dataset="alpha", chunk_size=4)

    metadata = json.loads((_unit(out) / "dataset_metadata.json").read_text())
    assert list(metadata["datasets"]) == ["alpha"]


def test_an_identical_recompile_does_not_conflict_on_hook_counts(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": _COUNTS, "add_per_file": True}
    )
    out = tmp_path / "out"
    compile_workflow_file(workflow, outdir=out, dataset="alpha", chunk_size=4)
    before = (_unit(out) / "manifest.yaml").read_bytes()

    compile_workflow_file(workflow, outdir=out, dataset="alpha", chunk_size=4)

    assert (_unit(out) / "manifest.yaml").read_bytes() == before


def test_a_changed_declared_count_still_conflicts(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    out = tmp_path / "out"
    first = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": _COUNTS, "add_per_file": True}
    )
    compile_workflow_file(first, outdir=out, dataset="alpha", chunk_size=4)
    changed = _hooked_workflow(
        tmp_path,
        toy_workflow,
        hook={"counts": _COUNTS, "add_per_file": True},
        alpha={"file_nevents": [5, 5], "nevents": 10},
    )

    with pytest.raises(PublishConflict):
        compile_workflow_file(changed, outdir=out, dataset="alpha", chunk_size=4)


def test_a_declared_count_is_kept_when_the_hook_disagrees(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path,
        toy_workflow,
        hook={"counts": {"toy://a0": 6, "toy://a1": 4}, "add_per_file": True},
        alpha={"file_nevents": [5, 4], "nevents": 9},
    )

    with pytest.warns(UserWarning, match="declared count is kept"):
        compile_workflow_file(
            workflow, outdir=tmp_path / "out", dataset="alpha", chunk_size=4
        )

    manifest = read_yaml(_unit(tmp_path / "out") / "manifest.yaml")
    assert manifest["file_nevents"] == [5, 4]
    assert manifest["count_origin"] == ["declared", "declared"]


def test_listing_agrees_with_the_compiled_partitions(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": _COUNTS, "add_per_file": True}
    )
    out = tmp_path / "out"
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        compile_workflow_file(workflow, outdir=out, dataset="alpha", chunk_size=4)

    assert (
        len(load_plan_file(out / "compile" / "plan.yaml", dataset="alpha").partitions)
        == 3
    )


def test_a_phase_hook_binds_with_scope_dataset_by_default() -> None:
    plan = toy_plan({"kind": "toy.file_counts"}, {"kind": "toy.silent", "scope": "run"})

    assert [(b["kind"], b["scope"]) for b in plan.hooks] == [
        ("toy.file_counts", "dataset"),
        ("toy.silent", "run"),
    ]


def test_counting_hooks_are_the_dataset_scope_bindings_that_produce_dataset_metadata() -> (
    None
):
    plan = toy_plan(
        {"kind": "toy.file_counts"},
        {"kind": "toy.plain_counts", "scope": "run"},
        {"kind": "toy.silent"},
    )

    assert counting_hook_names(plan) == ["toy.file_counts"]
    assert counting_hook_names(toy_plan()) == []


def test_partial_hook_counts_leave_the_other_files_whole(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": {"toy://a0": 5}, "add_per_file": True}
    )
    out = tmp_path / "out"

    with pytest.warns(UserWarning, match="1 of 2 files have no event count"):
        compile_workflow_file(workflow, outdir=out, dataset="alpha", chunk_size=4)

    manifest = read_yaml(_unit(out) / "manifest.yaml")
    assert manifest["file_nevents"] == [5, None]
    assert manifest["counted"] == [True, False]
    assert manifest["count_origin"] == ["hook", None]
    with pytest.warns(UserWarning, match="1 of 2 files have no event count"):
        plan = load_plan_file(out / "compile" / "plan.yaml", dataset="alpha")
    assert [(p.file, p.start, p.stop) for p in plan.partitions] == [
        ("toy://a0", 0, 4),
        ("toy://a0", 4, 5),
        ("toy://a1", None, None),
    ]


def test_the_compile_api_returns_the_partitions_a_job_loads(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": _COUNTS, "add_per_file": True}
    )
    out = tmp_path / "out"

    returned = compile_workflow_file(
        workflow, outdir=out, dataset="alpha", chunk_size=4
    )

    loaded = load_plan_file(out / "compile" / "plan.yaml", dataset="alpha")
    assert returned.partitions == loaded.partitions
    assert len(returned.partitions) == 3
    assert returned.context["datasets"]["alpha"]["file_nevents"] == [5, 4]


def test_listing_says_that_hook_counts_are_known_only_after_compile(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={"counts": _COUNTS, "add_per_file": True}
    )

    with pytest.raises(
        ValueError, match=r"only a dataset-level.*known only after `compile`"
    ):
        list_workflow_partitions(workflow, dataset="alpha", chunk_size=4)


def test_after_compile_hooks_see_only_the_selected_dataset(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path,
        toy_workflow,
        alpha={"file_nevents": [5, 4], "nevents": 9},
        extra_hooks=[{"kind": "toy.seen_datasets"}],
    )
    out = tmp_path / "out"

    compile_workflow_file(workflow, outdir=out, dataset="alpha", chunk_size=4)

    assert json.loads((_unit(out) / "seen_datasets.json").read_text()) == ["alpha"]


def test_the_hint_names_add_per_file_only_for_a_hook_that_has_it(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path, toy_workflow, hook={}, counting="plain_counts"
    )

    with pytest.raises(
        ValueError, match=r"toy\.plain_counts.*returned no per-file counts"
    ) as error:
        compile_workflow_file(
            workflow, outdir=tmp_path / "out", dataset="alpha", chunk_size=4
        )

    assert "add_per_file" not in str(error.value)


def test_a_run_scope_compile_hook_is_rejected_with_per_dataset(
    tmp_path: Path, toy_workflow: dict[str, Any]
) -> None:
    workflow = _hooked_workflow(
        tmp_path,
        toy_workflow,
        extra_hooks=[{"kind": "toy.silent", "scope": "run"}],
    )

    with pytest.raises(ValueError, match=r"toy\.silent.*scope 'run' is not supported"):
        compile_workflow_file(workflow, outdir=tmp_path / "out", dataset="alpha")
