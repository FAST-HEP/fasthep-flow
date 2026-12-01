from __future__ import annotations

import json
import os
import pickle
import tempfile
from dataclasses import asdict, is_dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml


def now_iso():
    return datetime.now(UTC).isoformat()


def write_json(obj: dict[str, Any], path: str | Path) -> str:
    path = Path(path)
    ensure_dir(path)
    with path.open("w", encoding="utf-8") as f:
        json.dump(obj, f, indent=2, sort_keys=True)
    return str(path)


def read_json(path: str | Path) -> dict[str, Any]:
    """Read a JSON file that must hold an object."""
    with Path(path).open(encoding="utf-8") as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


def _umask() -> int:
    mask = os.umask(0)
    os.umask(mask)
    return mask


def atomic_write_bytes(path: str | Path, data: bytes, *, replace: bool = True) -> bool:
    """Write ``data`` to ``path`` so a reader never sees a partial file.

    The content goes to a temporary file in the same directory, is flushed to disk and then
    renamed over ``path`` (``replace=True``) or hard-linked to it (``replace=False``, which
    never overwrites: ``os.link`` fails when the target exists, so concurrent writers cannot
    replace each other). Returns False only when ``replace`` is false and ``path`` exists.
    """
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(dir=target.parent, prefix=f".{target.name}.")
    temp = Path(temp_name)
    try:
        with os.fdopen(fd, "wb") as handle:
            # mkstemp creates 0600 and a rename or link keeps it; readers on other uids
            # need what a plain write would give.
            os.fchmod(handle.fileno(), 0o666 & ~_umask())
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        if replace:
            temp.replace(target)
            return True
        try:
            os.link(temp, target)
        except FileExistsError:
            return False
        return True
    finally:
        temp.unlink(missing_ok=True)


def write_json_atomic(obj: Any, path: str | Path, *, sort_keys: bool = False) -> None:
    """Write ``obj`` as indented JSON with a trailing newline, atomically."""
    text = json.dumps(obj, indent=2, sort_keys=sort_keys) + "\n"
    atomic_write_bytes(path, text.encode("utf-8"))


def write_pickle(obj: Any, path: str | Path) -> str:
    path = Path(path)
    ensure_dir(path)
    with path.open("wb") as f:
        pickle.dump(obj, f, protocol=pickle.HIGHEST_PROTOCOL)
    return str(path)


def read_pickle(path: str | Path) -> Any:
    with Path(path).open("rb") as f:
        return pickle.load(f)


def read_yaml(path: str | Path) -> dict[str, Any]:
    with Path(path).open(encoding="utf-8") as f:
        return yaml.safe_load(f)


def write_yaml(obj: dict[str, Any], path: str | Path) -> None:
    with Path(path).open("w", encoding="utf-8") as f:
        yaml.safe_dump(obj, f, sort_keys=False)


def write_text(text: str, path: str | Path) -> None:
    with Path(path).open("w", encoding="utf-8") as f:
        f.write(text)


def ensure_dir(path: str | Path) -> Path:
    parent = Path(path).parent
    parent.mkdir(exist_ok=True, parents=True)
    return parent


def drop_none(data: dict[str, Any]) -> dict[str, Any]:
    """Return ``data`` without the keys whose value is ``None``."""
    return {key: value for key, value in data.items() if value is not None}


def to_dict(obj: Any) -> Any:
    """
    Convert dataclasses to plain dictionaries recursively.
    Leaves other objects unchanged.
    """
    if obj is None:
        return None
    if is_dataclass(obj) and not isinstance(obj, type):
        return asdict(obj)
    return obj
