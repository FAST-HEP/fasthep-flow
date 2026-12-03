from __future__ import annotations

from typing import Any, Protocol

from hepflow.model.backend import BackendResult
from hepflow.model.plan import ExecutionPlan
from hepflow.progress import ProgressReporter


class Backend(Protocol):
    name: str

    def run(
        self,
        plan: ExecutionPlan,
        *,
        ctx: dict[str, Any] | None = None,
        progress: ProgressReporter | None = None,
    ) -> BackendResult: ...
