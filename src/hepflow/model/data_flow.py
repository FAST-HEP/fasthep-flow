from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(slots=True)
class DataDependencyResult:
    consumes: set[str] = field(default_factory=set)
    produces: set[str] = field(default_factory=set)
    produces_if_input: dict[str, str] = field(default_factory=dict)
    """Symbols provided only when the input stream holds the named field (``when_input_has``)."""

    def apply_input_fields(self, input_fields: list[str]) -> None:
        """Provide the conditional symbols whose field is in the input stream."""
        self.produces.update(
            name
            for name, needed in self.produces_if_input.items()
            if needed in input_fields
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "consumes": sorted(self.consumes),
            "produces": sorted(self.produces),
            "produces_if_input": dict(sorted(self.produces_if_input.items())),
        }


@dataclass(slots=True, frozen=True)
class DependencyContext:
    known_functions: set[str]
    known_constants: set[str]
    context_symbols: set[str]
