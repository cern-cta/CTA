# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Build backend of cta-sdk: maturin, with the version of CTA.

Maturin only takes the version from a `pyproject.toml` or a `Cargo.toml`, whereas the one of the CTA packages depends on
the Git tag or the pipeline. This backend gives maturin a copy of `pyproject.toml` with the version.
"""

from __future__ import annotations

import os
import runpy
import shutil
import tempfile
import tomllib
from collections.abc import Generator, Mapping
from contextlib import chdir, contextmanager
from pathlib import Path
from typing import Any

import maturin

_ROOT = Path(__file__).resolve().parent
_WORKSPACE = _ROOT.parents[2]

_DYNAMIC_VERSION = 'dynamic      = ["version"]'

# Rather fail than let maturin download a toolchain, which is not the one the workspace needs.
os.environ.setdefault("MATURIN_NO_INSTALL_RUST", "1")

get_requires_for_build_wheel = maturin.get_requires_for_build_wheel
get_requires_for_build_editable = maturin.get_requires_for_build_editable


@contextmanager
def _project(*, editable: bool) -> Generator[str]:
    """Work in a copy of the project with its version, and return that version."""
    version = runpy.run_path(str(_WORKSPACE / "ci" / "build" / "cta_version.py"))["package_version"]()
    pyproject = (_ROOT / "pyproject.toml").read_text()
    if pyproject.count(_DYNAMIC_VERSION) != 1:
        raise RuntimeError(f"Expected one `{_DYNAMIC_VERSION}` in the pyproject.toml of cta-sdk")

    # in the workspace, for cargo to find its configuration
    target = _WORKSPACE / "target"
    target.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="cta-sdk-", dir=target) as directory:
        project = Path(directory)
        (project / "pyproject.toml").write_text(pyproject.replace(_DYNAMIC_VERSION, f'version = "{version}"'))
        (project / "README.md").symlink_to(_ROOT / "README.md")
        (project / "LICENSE").symlink_to(_WORKSPACE / "LICENSES" / "GPL-3.0-or-later.txt")
        if editable:
            # maturin resolves the link: the native module and the import path are in the source tree
            (project / "src").symlink_to(_ROOT / "src")
        else:
            # maturin only packages the files which are in the project
            shutil.copytree(_ROOT / "src", project / "src", ignore=shutil.ignore_patterns("_native*.so", "__pycache__"))
        with chdir(project):
            yield version


def _generate_protobuf() -> None:
    """Generate the modules the workflow client uses."""
    script = runpy.run_path(str(_ROOT / "scripts" / "gen_proto.py"))
    script["ensure_submodule"]()
    script["generate"]()


def prepare_metadata_for_build_wheel(metadata_directory: str, config_settings: Mapping[str, Any] | None = None) -> str:
    """Write the metadata `uv lock` needs. Unlike the hook of maturin, it works without Rust, as Renovate runs it."""
    with _project(editable=True) as version:
        project = tomllib.loads(Path("pyproject.toml").read_text())["project"]
    dist_info = Path(metadata_directory) / f"cta_sdk-{version}.dist-info"
    dist_info.mkdir()
    (dist_info / "METADATA").write_text(
        "\n".join(
            [
                "Metadata-Version: 2.4",
                f"Name: {project['name']}",
                f"Version: {version}",
                f"Requires-Python: {project['requires-python']}",
                *(f"Requires-Dist: {dependency}" for dependency in project["dependencies"]),
                "",
            ]
        )
    )
    return dist_info.name


prepare_metadata_for_build_editable = prepare_metadata_for_build_wheel


def build_sdist(sdist_directory: str, config_settings: Mapping[str, Any] | None = None) -> str:
    """Refuse to build a source archive."""
    raise RuntimeError("cta-sdk has no source archive, as it needs the repository: use `uv build --wheel`")


def build_wheel(
    wheel_directory: str, config_settings: Mapping[str, Any] | None = None, metadata_directory: str | None = None
) -> str:
    """Build a wheel, whose platform tag is the oldest one the native module works with."""
    _generate_protobuf()
    with _project(editable=False) as version:
        # the version the client sends to the frontend
        os.environ.setdefault("CTA_VERSION", version)
        settings = {"build-args": "--compatibility pypi --auditwheel check", **(config_settings or {})}
        # not the metadata directory: maturin would use these metadata, which are incomplete
        return maturin.build_wheel(wheel_directory, settings)


def build_editable(
    wheel_directory: str, config_settings: Mapping[str, Any] | None = None, metadata_directory: str | None = None
) -> str:
    """Build the native module in the source tree, and a wheel referring to the source tree."""
    _generate_protobuf()
    with _project(editable=True):
        return maturin.build_editable(wheel_directory, config_settings)
