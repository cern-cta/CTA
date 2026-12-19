# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check that the merge-train guard runs first in the default before_script and its overrides."""

from __future__ import annotations

import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

# CI files are grouped by stage, as enforced by check_gitlab_ci_single_stage.py.
# These stages are excluded from merge-train pipelines, so their jobs don't need the guard.
MERGE_TRAIN_EXCLUDED_STAGES = {"release", "report", "trigger"}


@dataclass(frozen=True)
class Reference:
    job: str
    key: str


GUARD = Reference(".scripts", "merge-train-guard")


class GitLabLoader(yaml.SafeLoader):
    pass


# Preserve GitLab's cross-file !reference nodes so they can be followed after all CI files are loaded.
def reference_constructor(loader: GitLabLoader, node: yaml.Node) -> Reference:
    if not isinstance(node, yaml.SequenceNode):
        raise TypeError("!reference must be a sequence")
    values = loader.construct_sequence(node)
    if len(values) != 2 or not all(isinstance(value, str) for value in values):
        raise ValueError("!reference must contain a job name and key")
    return Reference(values[0], values[1])


GitLabLoader.add_constructor("!reference", reference_constructor)


def find_ci_files(paths: list[Path]) -> list[Path]:
    files: set[Path] = set()
    for path in paths:
        if path.is_file() and path.name.endswith(".gitlab-ci.yml"):
            files.add(path)
        elif path.is_dir():
            files.update(candidate for candidate in path.rglob("*.gitlab-ci.yml") if candidate.is_file())
    return sorted(files)


def load_jobs(files: list[Path]) -> tuple[dict[str, dict[str, Any]], dict[str, Path]]:
    # Build one lookup across the root configuration and its includes, mirroring GitLab's merged configuration.
    jobs: dict[str, dict[str, Any]] = {}
    origins: dict[str, Path] = {}
    ignored = {"image", "include", "services", "spec", "stages", "variables", "workflow"}
    for path in files:
        for document in yaml.load_all(path.read_text(), Loader=GitLabLoader):
            if not isinstance(document, dict):
                continue
            for name, definition in document.items():
                if name not in ignored and isinstance(definition, dict):
                    jobs[name] = definition
                    origins[name] = path
    return jobs, origins


def starts_with_guard(job_name: str, jobs: dict[str, dict[str, Any]]) -> bool:
    # Follow shared setup templates until we reach the first command.
    visited: set[str] = set()
    while job_name not in visited:
        visited.add(job_name)
        commands = jobs.get(job_name, {}).get("before_script")
        if not isinstance(commands, list) or not commands:
            return False
        first = commands[0]
        if first == GUARD:
            return True
        if not isinstance(first, Reference) or first.key != "before_script":
            return False
        job_name = first.job
    return False


def stage_from_file(path: Path) -> str:
    return path.name.removesuffix(".gitlab-ci.yml")


def main() -> int:
    paths = [Path(argument) for argument in sys.argv[1:]] or [Path(".gitlab-ci.yml"), Path(".gitlab/ci")]
    files = find_ci_files(paths)
    if not files:
        print("ERROR: no GitLab CI files found", file=sys.stderr)
        return 2

    try:
        jobs, origins = load_jobs(files)
    except Exception as error:
        print(f"ERROR: failed to parse GitLab CI: {error}", file=sys.stderr)
        return 2

    # Check the root default even if the entire default section was removed.
    for path in files:
        if path.name == ".gitlab-ci.yml":
            jobs.setdefault("default", {})
            origins.setdefault("default", path)

    errors = [
        f"{origins[name]}: {name}.before_script must start with !reference [{GUARD.job}, {GUARD.key}]"
        for name, definition in jobs.items()
        if (name == "default" or "before_script" in definition)
        and stage_from_file(origins[name]) not in MERGE_TRAIN_EXCLUDED_STAGES
        and not starts_with_guard(name, jobs)
    ]
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
