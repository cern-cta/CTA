#!/usr/bin/env python3

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Keep each GitLab CI stage in its own job file."""

import sys
from pathlib import Path

import yaml


class GitLabLoader(yaml.SafeLoader):
    pass


def unknown_tag_handler(loader: GitLabLoader, _tag: str, node: yaml.Node) -> object:
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    if isinstance(node, yaml.MappingNode):
        return loader.construct_mapping(node)
    if isinstance(node, yaml.ScalarNode):
        return loader.construct_scalar(node)
    raise TypeError(f"Unsupported YAML node type: {type(node).__name__}")


GitLabLoader.add_multi_constructor("!", unknown_tag_handler)


def stages_in(path: Path) -> set[str]:
    stages: set[str] = set()

    for document in yaml.load_all(path.read_text(), Loader=GitLabLoader):
        if not isinstance(document, dict):
            continue

        for definition in document.values():
            if isinstance(definition, dict) and isinstance(definition.get("stage"), str):
                stages.add(definition["stage"])

    return stages


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(".gitlab/ci")
    files = [root] if root.is_file() else sorted(root.rglob("*.gitlab-ci.yml"))
    stage_files: dict[str, Path] = {}
    failed = False

    for path in files:
        stages = stages_in(path)
        if len(stages) > 1:
            print(f"{path}: jobs use multiple stages: {', '.join(sorted(stages))}", file=sys.stderr)
            failed = True

        for stage in sorted(stages):
            previous = stage_files.setdefault(stage, path)
            if previous != path:
                print(f"{path}: stage '{stage}' is already declared in {previous}", file=sys.stderr)
                failed = True

    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
