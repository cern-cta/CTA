# SPDX-FileCopyrightText: 2022 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Embed catalogue SQL in a C++ map indexed by schema version and database type."""

import argparse
import json
from pathlib import Path


def schema_map(manifest: Path) -> str:
    versions: dict[str, list[str]] = {}
    for entry in manifest.read_text(encoding="utf-8").splitlines():
        version, database, filename = entry.split(" ", 2)
        sql = Path(filename).read_text(encoding="utf-8")
        if not sql.strip():
            raise ValueError(f"Empty catalogue schema: {filename}")

        # Match the current schema constructors, which concatenate SQL lines without newlines.
        literals = "\n      ".join(json.dumps(line, ensure_ascii=False) for line in sql.splitlines())
        versions.setdefault(version, []).append(f'    {{"{database}", {literals}}},\n')

    if not versions:
        raise ValueError(f"No catalogue schemas in {manifest}")

    rows: list[str] = []
    for version, entries in versions.items():
        rows.append(f'  {{"{version}", {{\n')
        rows.extend(entries)
        rows.append("  }},\n")
    return "".join(rows)


def generate_header(manifest: Path, template: Path, output: Path) -> None:
    contents = template.read_text(encoding="utf-8")
    if contents.count("@schema_map@") != 1:
        raise ValueError(f"Expected one @schema_map@ placeholder in {template}")
    header = contents.replace("@schema_map@", schema_map(manifest))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(header, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path, help="One version, database and SQL path per line")
    parser.add_argument("template", type=Path, help="C++ header template")
    parser.add_argument("output", type=Path, help="Generated header")
    args = parser.parse_args()
    try:
        generate_header(args.manifest, args.template, args.output)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
