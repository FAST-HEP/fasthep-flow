from __future__ import annotations

import warnings
from collections.abc import Callable
from dataclasses import dataclass
from importlib import resources
from importlib.resources.abc import Traversable
from pathlib import Path
from typing import Any

import yaml

from hepflow.compiler.input_paths import resolve_input_path
from hepflow.registry.merge import RegistryLayer


@dataclass(frozen=True, slots=True)
class ProfileSource:
    ref: str
    owner: str
    filename: str
    path: str
    source: Path | Traversable


@dataclass(frozen=True, slots=True)
class ProfileInclude:
    name: str
    optional: bool = False
    backends: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ProfileExpansion:
    names: list[str]
    skipped_optional: list[dict[str, str]]


def project_profile_dir(root: Path) -> Path:
    """Return the project-local directory reserved for explicit profile files."""
    return root / ".hepflow" / "profiles"


def default_profile_search_paths(root: Path) -> list[Path]:
    """Return profile search paths for future explicit profile loading.

    Future config provenance should merge in this order:
    builtin defaults < selected profile configs < workflow.yaml < CLI overrides.
    Packaged builtin profile templates can be appended here once real profiles
    exist.
    """
    return [
        project_profile_dir(root),
    ]


def normalize_profile_names(raw: Any) -> list[str]:
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError("use.profiles must be a list of strings")
    names: list[str] = []
    for index, item in enumerate(raw):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"use.profiles[{index}] must be a non-empty string")
        names.append(item.strip())
    return names


class ProfileLoader:
    """Loads and expands the profiles of one compile; each profile file is read once.

    The cache lives as long as the loader, so a compile that asks for the same profile from
    several places (the expansion and each section) reads it once and warns about a deprecated
    entry-directory fallback once.
    """

    def __init__(self, *, project_root: Path, entry_dir: Path | None = None) -> None:
        self.project_root = project_root
        self.entry_dir = entry_dir
        self._loaded: dict[str, tuple[dict[str, Any], dict[str, str]]] = {}

    def load(self, name: str) -> tuple[dict[str, Any], dict[str, str]]:
        """The YAML mapping of a profile and its provenance (``{"path": ...}``)."""
        if name not in self._loaded:
            self._loaded[name] = _load_profile_with_provenance(
                name, project_root=self.project_root, entry_dir=self.entry_dir
            )
        return self._loaded[name]

    def expand(self, names: list[str]) -> ProfileExpansion:
        """Expand profile includes and report optional includes skipped as missing."""
        expanded: list[str] = []
        skipped_optional: list[dict[str, str]] = []
        for name in names:
            _expand_profile_name(
                name,
                load=self.load,
                stack=[],
                expanded=expanded,
                skipped_optional=skipped_optional,
            )
        return ProfileExpansion(names=expanded, skipped_optional=skipped_optional)


def expand_profile_names(
    names: list[str],
    *,
    project_root: Path,
    entry_dir: Path | None = None,
) -> list[str]:
    """Expand profile includes while preserving explicit profile order."""
    return (
        ProfileLoader(project_root=project_root, entry_dir=entry_dir)
        .expand(names)
        .names
    )


def load_profile_config(
    name: str,
    *,
    project_root: Path,
    entry_dir: Path | None = None,
) -> dict[str, Any]:
    """Load a selected profile from project-local profiles, then packaged profiles."""
    return _load_profile_with_provenance(
        name, project_root=project_root, entry_dir=entry_dir
    )[0]


def load_profile_registry_layer(
    name: str,
    *,
    project_root: Path,
    entry_dir: Path | None = None,
) -> RegistryLayer:
    config, provenance = _load_profile_with_provenance(
        name, project_root=project_root, entry_dir=entry_dir
    )
    return RegistryLayer(
        name=name,
        kind="profile",
        registry=dict(config.get("registry") or {}),
        path=provenance["path"],
    )


def resolve_profile_source(
    name: str,
    *,
    project_root: Path,
    entry_dir: Path | None = None,
) -> ProfileSource:
    """Resolve a profile reference without loading its YAML content."""
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Profile name must be a non-empty string")
    name = name.strip()
    if ":" in name:
        return _resolve_qualified_package_profile(name)
    if _looks_like_path(name):
        return _resolve_local_profile_path(
            name, project_root=project_root, entry_dir=entry_dir
        )

    if "/" in name or "\\" in name or name in {".", ".."}:
        raise ValueError(f"Invalid profile name: {name!r}")

    filename = f"{name}.yaml"
    local_path = project_profile_dir(project_root) / filename
    if local_path.exists():
        return ProfileSource(
            ref=name,
            owner="local",
            filename=local_path.name,
            path=str(local_path.relative_to(project_root)),
            source=local_path,
        )
    if entry_dir is not None:
        fallback_path = project_profile_dir(entry_dir) / filename
        if fallback_path.exists():
            warnings.warn(
                f"profile {name!r} was not found in "
                f"{project_profile_dir(project_root)}; using the entry file's "
                f"directory {entry_dir}. Profiles now resolve against the project "
                "root; this fallback is deprecated.",
                FutureWarning,
                stacklevel=2,
            )
            return ProfileSource(
                ref=name,
                owner="local",
                filename=fallback_path.name,
                path=str(fallback_path.relative_to(entry_dir)),
                source=fallback_path,
            )

    package_resource = resources.files("hepflow.profiles").joinpath(filename)
    if package_resource.is_file():
        return ProfileSource(
            ref=name,
            owner="hepflow",
            filename=filename,
            path=f"package:hepflow.profiles/{filename}",
            source=package_resource,
        )

    raise FileNotFoundError(
        f"Profile {name!r} not found in {project_profile_dir(project_root)} "
        f"or package hepflow.profiles"
    )


def _load_profile_with_provenance(
    name: str,
    *,
    project_root: Path,
    entry_dir: Path | None = None,
) -> tuple[dict[str, Any], dict[str, str]]:
    profile = resolve_profile_source(
        name, project_root=project_root, entry_dir=entry_dir
    )
    loaded = yaml.safe_load(profile.source.read_text(encoding="utf-8")) or {}
    if not isinstance(loaded, dict):
        raise ValueError(f"Profile {name!r} must contain a YAML mapping")
    return loaded, {"path": profile.path}


def _resolve_qualified_package_profile(
    name: str,
) -> ProfileSource:
    package_name, profile_name = name.split(":", 1)
    if not package_name or not profile_name:
        raise ValueError(
            f"Invalid qualified profile name {name!r}; expected package:profile"
        )
    if "/" in profile_name or "\\" in profile_name or profile_name in {".", ".."}:
        raise ValueError(f"Invalid profile name: {profile_name!r}")

    package = f"{package_name}.profiles"
    filename = f"{profile_name}.yaml"
    try:
        package_resource = resources.files(package).joinpath(filename)
    except ModuleNotFoundError as exc:
        raise FileNotFoundError(
            f"Profile package {package!r} not found while loading {name!r}"
        ) from exc

    if not package_resource.is_file():
        raise FileNotFoundError(
            f"Profile {name!r} not found at package:{package}/{filename}"
        )

    return ProfileSource(
        ref=name,
        owner=package_name,
        filename=filename,
        path=f"package:{package}/{filename}",
        source=package_resource,
    )


def _resolve_local_profile_path(
    name: str,
    *,
    project_root: Path,
    entry_dir: Path | None = None,
) -> ProfileSource:
    try:
        resolved = resolve_input_path(
            name,
            role=f"profile {name!r}",
            root=project_root,
            entry_dir=entry_dir,
        )
    except FileNotFoundError as exc:
        raise FileNotFoundError(f"Profile path {name!r} not found") from exc
    profile_path = Path(resolved.resolved)
    if not profile_path.is_file():
        raise FileNotFoundError(f"Profile path {name!r} not found")
    return ProfileSource(
        ref=name,
        owner="local",
        filename=profile_path.name,
        path=str(profile_path),
        source=profile_path,
    )


def _looks_like_path(name: str) -> bool:
    return (
        "/" in name
        or "\\" in name
        or name in {".", ".."}
        or name.startswith(".")
        or name.endswith((".yaml", ".yml"))
    )


def _expand_profile_name(
    name: str,
    *,
    load: Callable[[str], tuple[dict[str, Any], dict[str, str]]],
    stack: list[str],
    expanded: list[str],
    skipped_optional: list[dict[str, str]],
) -> None:
    if name in stack:
        cycle = " -> ".join([*stack, name])
        raise ValueError(f"profile include cycle detected: {cycle}")

    config, _provenance = load(name)
    includes = _profile_includes(config, name)
    if not includes:
        expanded.append(name)
        return

    for include in includes:
        try:
            _expand_profile_name(
                include.name,
                load=load,
                stack=[*stack, name],
                expanded=expanded,
                skipped_optional=skipped_optional,
            )
        except FileNotFoundError as exc:
            if include.optional:
                skipped_optional.append(
                    {
                        "profile": include.name,
                        "included_by": name,
                        "backends": ",".join(include.backends),
                        "reason": str(exc),
                    }
                )
                continue
            raise


def _profile_includes(config: dict[str, Any], name: str) -> list[ProfileInclude]:
    raw = config.get("includes", [])
    if raw is None:
        return []
    if not isinstance(raw, list):
        raise ValueError(f"Profile {name!r} includes must be a list of strings")
    includes: list[ProfileInclude] = []
    for index, item in enumerate(raw):
        if isinstance(item, str) and item.strip():
            includes.append(ProfileInclude(name=item.strip()))
            continue
        if isinstance(item, dict):
            include_name = item.get("profile", item.get("name"))
            if not isinstance(include_name, str) or not include_name.strip():
                raise ValueError(
                    f"Profile {name!r} includes[{index}].profile must be a "
                    "non-empty string"
                )
            optional = item.get("optional", False)
            if not isinstance(optional, bool):
                raise ValueError(
                    f"Profile {name!r} includes[{index}].optional must be a boolean"
                )
            provides = item.get("provides") or {}
            if not isinstance(provides, dict):
                raise ValueError(
                    f"Profile {name!r} includes[{index}].provides must be a mapping"
                )
            backends = _provided_backend_names(provides, name, index)
            includes.append(
                ProfileInclude(
                    name=include_name.strip(),
                    optional=optional,
                    backends=tuple(backends),
                )
            )
            continue
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                f"Profile {name!r} includes[{index}] must be a non-empty string"
            )
    return includes


def _provided_backend_names(
    provides: dict[str, Any],
    profile_name: str,
    include_index: int,
) -> list[str]:
    raw = provides.get("backends") or []
    if not isinstance(raw, list):
        raise ValueError(
            f"Profile {profile_name!r} includes[{include_index}].provides.backends "
            "must be a list of strings"
        )
    backends: list[str] = []
    for backend_index, item in enumerate(raw):
        if not isinstance(item, str) or not item.strip():
            raise ValueError(
                f"Profile {profile_name!r} includes[{include_index}]"
                f".provides.backends[{backend_index}] must be a non-empty string"
            )
        backends.append(item.strip())
    return backends
