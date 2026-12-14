"""Registry ``spec`` overrides used by the hook description tests."""

from __future__ import annotations

OVERRIDE_SPEC = {
    "name": "toy.context",
    "kind": "hook",
    "lifecycle": {"events": ["run.partition_start"]},
    "result": {"context": ["overridden"]},
}
