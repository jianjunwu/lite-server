#!/usr/bin/env python3
"""Validate the Cargo workspace metadata contract.

The workspace keeps one version, edition, license, and MSRV, one resolver, and
one dependency-version table. Internal crates are not publishable and live as
immediate children of ``crates/``; only the public facades keep their
``lite-server-*`` names, with the root ``lite-server`` package at the
repository root and every other facade an immediate child of ``facades/``.

The layering rules live in ``tools/check_architecture.py``; this gate only
owns manifest structure, placement, and version alignment. Version alignment
spans ``Cargo.toml``, ``pyproject.toml``, and the ``uv.lock`` project entry.

Usage:
    python tools/check_workspace.py [--root PATH]
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

try:  # Python 3.11+
    import tomllib
except ModuleNotFoundError:  # pragma: no cover - Python 3.10 (CI)
    import tomli as tomllib  # type: ignore[no-redef]

DEFAULT_ROOT = Path(__file__).resolve().parents[1]

# Packages that keep a publishable name for downstream consumers. Every other
# workspace member is internal and must set `publish = false`.
PUBLIC_FACADES = frozenset(
    {
        "lite-server",
        "lite-server-worker",
        "lite-server-worker-protocol",
    }
)

# `core` shadows the sysroot crate and `http` shadows the external HTTP crate in
# consumers; both names are forbidden.
FORBIDDEN_NAMES = frozenset({"core", "http"})

# Placement contract: internal crates are immediate children of `crates/`,
# public facades (other than the root package) immediate children of
# `facades/`. Anything deeper or in another container hides a crate from the
# layering and file-size gates, which scan those two roots.
INTERNAL_CONTAINER = "crates"
FACADE_CONTAINER = "facades"

INHERITED_FIELDS = ("version", "edition", "license", "rust-version")

# The Python distribution name in pyproject.toml and the editable project entry
# in uv.lock. Keeping its locked version aligned with the Rust/Python manifests
# prevents a release bump from shipping a lockfile that resolves the old code.
LOCKED_PROJECT = "miraserver"


def load_toml(path: Path) -> dict:
    with path.open("rb") as handle:
        return tomllib.load(handle)


def declared_lock_version(lockfile: dict, name: str) -> str | None:
    """Return the version recorded for ``name`` in a uv lockfile.

    ``uv.lock`` lists every resolved distribution as an array of ``[[package]]``
    tables, so the project entry is located by name rather than by position.
    A missing or non-string version is reported as ``None`` so the caller can
    fail closed.
    """
    packages = lockfile.get("package")
    if not isinstance(packages, list):
        return None
    for entry in packages:
        if not isinstance(entry, dict) or entry.get("name") != name:
            continue
        version = entry.get("version")
        if isinstance(version, str):
            return version.strip() or None
        return None
    return None


def member_manifests(root: Path, workspace: dict) -> list[Path]:
    members = workspace.get("members")
    if not isinstance(members, list) or not members:
        return []
    return [root / member / "Cargo.toml" for member in members]


def declared_pyproject_license(pyproject: dict) -> str | None:
    """Return the license declared by pyproject.toml, if any.

    Accepts both the legacy table form (``license = {text = "MIT"}``) and the
    PEP 639 SPDX string form. A ``file`` reference cannot be compared to a
    Cargo SPDX expression, so it is treated as undeclared.
    """
    license_field = pyproject.get("project", {}).get("license")
    if isinstance(license_field, str):
        return license_field.strip() or None
    if isinstance(license_field, dict):
        text = license_field.get("text")
        if isinstance(text, str):
            return text.strip() or None
    return None


def validate(root: Path) -> list[str]:
    errors: list[str] = []
    manifest_path = root / "Cargo.toml"
    try:
        manifest = load_toml(manifest_path)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        return [f"{manifest_path}: {exc}"]

    workspace = manifest.get("workspace")
    if not isinstance(workspace, dict):
        return [f"{manifest_path}: missing [workspace]"]

    if workspace.get("resolver") != "2":
        errors.append("workspace: `resolver` must be \"2\"")

    package = workspace.get("package")
    if not isinstance(package, dict):
        errors.append("workspace: missing [workspace.package]")
        package = {}
    for field in INHERITED_FIELDS:
        if not isinstance(package.get(field), str) or not package[field].strip():
            errors.append(f"workspace.package: missing non-empty `{field}`")

    if not isinstance(workspace.get("dependencies"), dict):
        errors.append("workspace: missing [workspace.dependencies]")

    version = package.get("version")
    project_version = None
    pyproject_path = root / "pyproject.toml"
    if pyproject_path.is_file():
        try:
            pyproject = load_toml(pyproject_path)
            project_version = pyproject.get("project", {}).get("version")
            if project_version != version:
                errors.append(
                    "version: workspace.package.version "
                    f"({version!r}) != pyproject [project].version "
                    f"({project_version!r})"
                )
            project_license = declared_pyproject_license(pyproject)
            workspace_license = package.get("license")
            if project_license and project_license != workspace_license:
                errors.append(
                    "license: workspace.package.license "
                    f"({workspace_license!r}) != pyproject [project].license "
                    f"({project_license!r})"
                )
        except (OSError, tomllib.TOMLDecodeError) as exc:
            errors.append(f"{pyproject_path}: {exc}")

    lock_path = root / "uv.lock"
    try:
        lockfile = load_toml(lock_path)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        errors.append(f"{lock_path}: {exc}")
    else:
        lock_version = declared_lock_version(lockfile, LOCKED_PROJECT)
        if lock_version is None:
            errors.append(
                f"{lock_path}: missing non-empty [package] name = "
                f'"{LOCKED_PROJECT}" version'
            )
        elif isinstance(version, str) and version.strip() and lock_version != version:
            errors.append(
                "version: mismatched across Cargo.toml "
                f"[workspace.package].version ({version!r}), pyproject.toml "
                f"[project].version ({project_version!r}), and uv.lock "
                f"[[package]] {LOCKED_PROJECT}.version ({lock_version!r}); "
                "update Cargo.toml, pyproject.toml, and uv.lock"
            )

    manifests = member_manifests(root, workspace)
    if not manifests:
        errors.append("workspace: `members` must be a non-empty list")
        return errors

    # The composition root is a package in the same manifest as the workspace.
    manifests.insert(0, manifest_path)

    seen: set[str] = set()
    for path in manifests:
        if not path.is_file():
            errors.append(f"member: {path} is missing")
            continue
        try:
            member = load_toml(path)
        except (OSError, tomllib.TOMLDecodeError) as exc:
            errors.append(f"{path}: {exc}")
            continue
        member_package = member.get("package")
        if not isinstance(member_package, dict):
            errors.append(f"{path}: missing [package]")
            continue
        name = member_package.get("name")
        if not isinstance(name, str) or not name.strip():
            errors.append(f"{path}: missing package.name")
            continue
        if name in seen:
            errors.append(f"{path}: duplicate package name {name!r}")
        seen.add(name)

        if name in FORBIDDEN_NAMES:
            errors.append(f"{path}: package name {name!r} is forbidden")

        for field in INHERITED_FIELDS:
            inherited = member_package.get(field)
            if isinstance(inherited, dict) and inherited.get("workspace") is True:
                continue
            errors.append(
                f"{path}: package.{field} must inherit from [workspace.package] "
                f"(`{field}.workspace = true`)"
            )

        publishable = member_package.get("publish")
        if (
            name not in PUBLIC_FACADES
            and publishable is not False
            and publishable != []
        ):
            errors.append(
                f"{path}: internal crate {name!r} must set `publish = false`"
            )

        # The root package lives in the workspace manifest itself; every other
        # member is placed by its container directory.
        if path != manifest_path:
            try:
                parts = path.parent.relative_to(root).parts
            except ValueError:
                parts = ()
            if name in PUBLIC_FACADES:
                if len(parts) != 2 or parts[0] != FACADE_CONTAINER:
                    errors.append(
                        f"{path}: public facade {name!r} must be an immediate "
                        f"child of {FACADE_CONTAINER}/"
                    )
            elif len(parts) != 2 or parts[0] != INTERNAL_CONTAINER:
                errors.append(
                    f"{path}: internal crate {name!r} must be an immediate "
                    f"child of {INTERNAL_CONTAINER}/"
                )

    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=DEFAULT_ROOT,
        help="repository root (default: repository root)",
    )
    args = parser.parse_args(argv)
    errors = validate(args.root.resolve())
    if errors:
        print("check-workspace: violations found:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        return 1
    print("check-workspace: metadata and version alignment are valid.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
