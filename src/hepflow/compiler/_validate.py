"""Small shape checks shared by the compiler's normalisers."""

from __future__ import annotations

from typing import Any


def ensure_mapping(x: Any, where: str) -> dict[str, Any]:
    if not isinstance(x, dict):
        raise ValueError(f"{where} must be a mapping")
    return x


def list_of_strings(raw: list[Any], where: str) -> list[str]:
    out: list[str] = []
    for idx, item in enumerate(raw):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"{where}[{idx}] must be a non-empty string")
        out.append(item.strip())
    return out


def optional_string(raw: Any, where: str) -> str | None:
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{where} must be a non-empty string")
    return raw.strip()
