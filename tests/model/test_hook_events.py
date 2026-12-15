from __future__ import annotations

import pytest

from hepflow.model.hook_events import COMPILE_EVENTS, EVENT_SCOPES, validate_event


@pytest.mark.parametrize("event", sorted(COMPILE_EVENTS))
def test_compile_events_are_valid(event: str) -> None:
    assert validate_event(event) == event


def test_compile_events_have_their_scopes() -> None:
    assert EVENT_SCOPES["compile.after_datasets"] == {"run", "dataset"}
    assert EVENT_SCOPES["compile.after_compile"] == {"run", "dataset"}
    assert EVENT_SCOPES["compile.param"] == {"node"}
    assert EVENT_SCOPES["compile.node"] == {"node"}


def test_post_events_are_still_rejected() -> None:
    with pytest.raises(ValueError, match="not implemented yet"):
        validate_event("post.end")


def test_unknown_event_lists_the_known_ones() -> None:
    with pytest.raises(ValueError, match=r"compile\.node.*run\.end"):
        validate_event("compile.bogus")
