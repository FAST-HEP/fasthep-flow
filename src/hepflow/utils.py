from __future__ import annotations

import inspect
import json
import pickle
from dataclasses import asdict, is_dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml
from fasthep_toolbench.jsonio import atomic_write_bytes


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


def _keyword_parameters(func: Any) -> tuple[set[str], bool]:
    """The names ``func`` takes by keyword and whether it also takes ``**kwargs``."""
    try:
        parameters = inspect.signature(func).parameters.values()
    except (TypeError, ValueError):
        return set(), False
    by_keyword = {
        inspect.Parameter.KEYWORD_ONLY,
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
    }
    names = {p.name for p in parameters if p.kind in by_keyword}
    return names, any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters)


def accepts_keyword(func: Any, name: str) -> bool:
    """Whether ``func(**{name: ...})`` is accepted: a parameter of that name or ``**kwargs``."""
    names, var_keyword = _keyword_parameters(func)
    return var_keyword or name in names


def filter_keywords(func: Any, kwargs: dict[str, Any]) -> dict[str, Any]:
    """``kwargs`` without the entries ``func`` does not accept (all of them for ``**kwargs``)."""
    names, var_keyword = _keyword_parameters(func)
    if var_keyword:
        return dict(kwargs)
    return {key: value for key, value in kwargs.items() if key in names}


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
