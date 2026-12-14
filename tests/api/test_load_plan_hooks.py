from __future__ import annotations

from pathlib import Path

import pytest

from hepflow.api import load_plan_file
from hepflow.utils import write_yaml


def test_plan_with_old_execution_hooks_is_rejected_with_the_new_name(
    tmp_path: Path,
) -> None:
    path = tmp_path / "plan.yaml"
    write_yaml({"execution_hooks": [{"kind": "x"}]}, path)

    with pytest.raises(ValueError, match="predates 'hooks'"):
        load_plan_file(path)


def test_plan_with_empty_old_hooks_key_loads(tmp_path: Path) -> None:
    path = tmp_path / "plan.yaml"
    write_yaml({"execution_hooks": [], "hooks": []}, path)

    assert load_plan_file(path).hooks == []
