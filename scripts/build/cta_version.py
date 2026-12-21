# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Print the CTA source version, image tag or package version.

With no arguments, print the local version (<major>.dev1).

Examples:
  python3 scripts/build/cta_version.py source --pipeline-id 123
  python3 scripts/build/cta_version.py source --tag v6.1.0.rc1
  python3 scripts/build/cta_version.py image v6.1.0.rc1 el9 pgsched oracle
  python3 scripts/build/cta_version.py native v6.1.0.rc1 el9 pgsched oracle
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
from pathlib import Path

# Shared by release tooling and artifact builders.
BASE_RE = re.compile(r"^v([1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$")
TAG_RE = re.compile(r"^v([1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:\.(rc|dev)([1-9][0-9]*))?$")
DEVELOPMENT_RE = re.compile(r"^[1-9][0-9]*\.dev[1-9][0-9]*(\.g[a-f0-9]+)?$")

PLATFORM_RE = re.compile(r"el[0-9]+|(?:debian|ubuntu)[0-9]+(?:\.[0-9]+)*")
REPOSITORY = Path(__file__).resolve().parents[2]


def major_version(project_file: Path = REPOSITORY / "project.json") -> int:
    """Read the positive integer software series from project.json."""
    major = json.loads(project_file.read_text())["majorVersion"]
    if type(major) is not int or major < 1:
        raise ValueError("majorVersion must be a positive integer")
    return major


def validate_source(version: str) -> None:
    """Require a neutral source version without a v prefix or build suffixes."""
    if not (TAG_RE.fullmatch(f"v{version}") or DEVELOPMENT_RE.fullmatch(version)):
        raise ValueError(f"Invalid CTA source version: {version}")


# The original objectstore build with Oracle support has no suffix.
BUILD_VARIANTS = {
    ("objectstore", "oracle"): "",
    ("objectstore", "postgres"): "pgcat",
    ("pgsched", "oracle"): "pgsched",
    ("pgsched", "postgres"): "pgall",
}


def build_variant(scheduler: str, catalogue: str) -> str:
    """Return the backend suffix shared by image tags and native packages."""
    try:
        return BUILD_VARIANTS[scheduler, catalogue]
    except KeyError as error:
        raise ValueError(f"Invalid scheduler/catalogue configuration: {scheduler}/{catalogue}") from error


def image_version(version: str, platform: str, variant: str) -> str:
    """Format validated source/build inputs as a container image tag."""
    return f"{version}{'.' + variant if variant else ''}.{platform}"


def native_version(version: str, platform: str, variant: str) -> str:
    """Format validated source/build inputs as an RPM or Debian version-release."""
    revision = "1" + (f".{variant}" if variant else "")
    if platform.startswith("el"):
        revision += f".{platform}"
    upstream = version.replace(".dev", "~dev").replace(".rc", "~rc")
    return f"{upstream}-{revision}"


def source_version(tag: str | None = None, pipeline_id: str | None = None) -> str:
    """Use explicit CI release tags, identifiable CI builds, or a fixed local version."""

    def git(*args: str) -> str:
        return subprocess.check_output(["git", *args], cwd=REPOSITORY, text=True).strip()  # noqa: S603, S607

    if tag:
        tags = git("tag", "--points-at", "HEAD").splitlines()
        match = TAG_RE.fullmatch(tag)
        if tag not in tags or not match:
            raise ValueError(f"Tag is not a valid release tag at HEAD: {tag}")
        # Direct Git tags must obey the same major-version rule as the release tool.
        major = major_version()
        if int(match[1]) != major:
            raise ValueError(f"Release {tag} does not match majorVersion {major} in project.json")
        if git("status", "--porcelain", "--untracked-files=normal"):
            raise ValueError("Cannot build a release version from a dirty checkout")
        return tag[1:]

    major = major_version()
    if pipeline_id is None:
        # Local rebuilds intentionally reuse one version, regardless of Git state.
        return f"{major}.dev1"
    if not re.fullmatch(r"[1-9][0-9]*", pipeline_id):
        raise ValueError("Pipeline ID must be a positive integer")
    sha = git("rev-parse", "--short=8", "HEAD")
    return f"{major}.dev{pipeline_id}.g{sha}"


def package_version() -> str:
    """Translate the neutral version to PEP 440; Hatch handles archive metadata."""
    # Hatch invokes this hook without CLI arguments.
    tag = os.environ.get("CI_COMMIT_TAG")
    version = os.environ.get("CTA_VERSION_BASE")
    if version is None:
        version = source_version(tag, os.environ.get("CI_PIPELINE_ID"))
    else:
        # Reuse pipeline metadata so job-generated files cannot rename development builds.
        validate_source(version)
        if tag and version != source_version(tag):
            # source_version also enforces the release tag and clean-checkout checks.
            raise ValueError("CTA_VERSION_BASE does not match CI_COMMIT_TAG")
    return version.replace(".rc", "rc").replace(".g", "+g", 1)


def main() -> None:
    """Print one requested version; report invalid inputs without a traceback."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.set_defaults(tag=None, pipeline_id=None)
    commands = parser.add_subparsers(dest="command", title="commands")
    source = commands.add_parser(
        "source",
        help="Print the source version",
        description="Without a tag or pipeline ID, print the local version (<major>.dev1).",
    )
    source.add_argument("--pipeline-id", metavar="ID", help="Pipeline ID for a development build")
    source.add_argument("--tag", help="Release tag at HEAD in a clean checkout. Takes precedence over --pipeline-id.")
    major = commands.add_parser("major", help="Read the major version from project.json")
    major.add_argument(
        "project_file",
        nargs="?",
        type=Path,
        default=REPOSITORY / "project.json",
        help="Path to project.json (default: repository root)",
    )
    for name, help_text in [
        ("image", "Format a container image tag"),
        ("native", "Format an RPM or Debian package version"),
    ]:
        artifact = commands.add_parser(name, help=help_text)
        artifact.add_argument("version", help="Source version without build suffixes, e.g. 6.1.0 or v6.1.0")
        artifact.add_argument("platform", help="Target platform, e.g. el9 or debian13")
        artifact.add_argument("scheduler", choices=["objectstore", "pgsched"], help="Scheduler backend")
        artifact.add_argument("catalogue", choices=["oracle", "postgres"], help="Catalogue backend")
    args = parser.parse_args()
    try:
        if args.command == "major":
            print(major_version(args.project_file))
        elif args.command in {"image", "native"}:
            # Validate once at the CLI boundary; formatters only render known inputs.
            version = args.version.removeprefix("v")
            validate_source(version)
            if not PLATFORM_RE.fullmatch(args.platform):
                parser.error(f"Invalid CTA platform: {args.platform}")
            variant = build_variant(args.scheduler, args.catalogue)
            formatter = image_version if args.command == "image" else native_version
            print(formatter(version, args.platform, variant))
        else:
            print(source_version(args.tag, args.pipeline_id))
    except (ValueError, OSError, KeyError, subprocess.CalledProcessError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
