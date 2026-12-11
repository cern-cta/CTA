# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later
"""Write a hash-pinned requirements.txt for one or more uv workspace packages.

Third-party dependencies come from uv.lock (via `uv export`). Workspace packages
are pinned as name==version with the hashes of the artifacts ALREADY BUILT in
the dist directory (nothing is built here), so the file can be installed from
your package repository once those artifacts are published.

Usage:
    python export_requirements.py cta-cli cta-worker
    python export_requirements.py -o deploy/requirements.txt -d build/dist cta-cli

Requires Python 3.11+ (tomllib) and uv on PATH. Run from the workspace root,
or pass --root.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
import sys
from collections import defaultdict
from pathlib import Path

import tomllib


def normalize(name: str) -> str:
    """PEP 503 name normalization: 'CTA_cli' -> 'cta-cli'."""
    return re.sub(r"[-_.]+", "-", name).lower()


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def uv_export(root: Path, packages: list[str], *extra: str) -> str:
    cmd = ["uv", "export", "--no-dev", "--no-header"]
    for pkg in packages:
        cmd += ["--package", pkg]
    cmd += list(extra)
    result = subprocess.run(cmd, check=True, cwd=root, capture_output=True, text=True)  # noqa: S603 - No shell; arguments passed separately.
    return result.stdout


def workspace_members(root: Path, packages: list[str]) -> dict[str, str | None]:
    """Return {normalized name: static version or None} for the members needed."""
    out = uv_export(
        root,
        packages,
        "--locked",
        "--only-emit-workspace",
        "--no-editable",
        "--no-hashes",
    )
    members: dict[str, str | None] = {}
    for line in out.splitlines():
        if not line.strip().startswith("."):
            continue
        pyproject = (root / line.strip() / "pyproject.toml").resolve()
        project = tomllib.loads(pyproject.read_text())["project"]
        dynamic = "version" in project.get("dynamic", [])
        members[normalize(project["name"])] = None if dynamic else project.get("version")
    if not members:
        sys.exit(f"error: no workspace members found for: {', '.join(packages)}")
    return members


def scan_dist(dist: Path) -> dict[str, dict[str, list[Path]]]:
    """Return {normalized name: {version: [artifact paths]}} for wheels and sdists."""
    found: dict[str, dict[str, list[Path]]] = defaultdict(lambda: defaultdict(list))
    for path in sorted(dist.iterdir()):
        fname = path.name
        if fname.endswith(".whl"):
            name, version = fname[: -len(".whl")].split("-")[:2]
        elif fname.endswith((".tar.gz", ".zip")):
            stem = fname[: -len(".tar.gz")] if fname.endswith(".tar.gz") else fname[: -len(".zip")]
            name, _, version = stem.rpartition("-")
        else:
            continue
        found[normalize(name)][version].append(path)
    return found


def main() -> None:
    # __doc__ is None under python -OO.
    parser = argparse.ArgumentParser(description=(__doc__ or "").partition("\n")[0])
    parser.add_argument("packages", nargs="+", help="workspace packages to export")
    parser.add_argument("-o", "--output", default="requirements.txt", type=Path)
    parser.add_argument("-d", "--dist", default="dist", type=Path)
    parser.add_argument("--root", default=".", type=Path, help="workspace root")
    args = parser.parse_args()

    root = args.root.resolve()
    dist = args.dist if args.dist.is_absolute() else root / args.dist
    if not dist.is_dir():
        sys.exit(f"error: dist directory not found: {dist}")

    members = workspace_members(root, args.packages)
    artifacts = scan_dist(dist)

    lines: list[str] = []
    errors: list[str] = []
    for name, expected in sorted(members.items()):
        versions = artifacts.get(name, {})
        if expected is not None:
            files = versions.get(expected)
            if not files:
                errors.append(f"{name}=={expected}: no built artifact in {dist}")
                continue
            version = expected
        elif len(versions) == 1:
            version, files = next(iter(versions.items()))
        else:
            found = ", ".join(sorted(versions)) or "none"
            errors.append(f"{name} (dynamic version): need exactly one version in {dist}, found {found}")
            continue
        hashes = [f"    --hash=sha256:{sha256(p)}" for p in files]
        lines.append(" \\\n".join([f"{name}=={version}", *hashes]))

    if errors:
        sys.exit("error:\n  " + "\n  ".join(errors))

    third_party = uv_export(root, args.packages, "--frozen", "--no-emit-workspace")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(third_party.rstrip("\n") + "\n\n" + "\n".join(lines) + "\n")
    print(f"wrote {args.output} ({len(lines)} workspace package(s))", file=sys.stderr)


if __name__ == "__main__":
    main()
