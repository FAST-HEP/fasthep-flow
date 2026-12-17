from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from hepflow.compiler.field_sets import UnmatchedHandoffError
from hepflow.workflow_fields import (
    compare_workflow_fields,
    describe_workflow_fields,
)


def test_describe_workflow_fields_compiles_in_memory(
    write_workflow: Any, tmp_path: Path
) -> None:
    path = write_workflow()

    stage = describe_workflow_fields(path)

    assert stage.workflow == str(path)
    assert stage.sources
    assert not (tmp_path / "compile").exists()


def test_compare_workflow_fields_rejects_unrelated_workflows(
    write_workflow: Any,
) -> None:
    first = write_workflow(filename="first.yaml")
    second = write_workflow(filename="second.yaml")

    with pytest.raises(UnmatchedHandoffError):
        compare_workflow_fields(first, [second])
