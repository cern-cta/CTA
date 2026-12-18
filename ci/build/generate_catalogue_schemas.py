# SPDX-FileCopyrightText: 2022 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Embed catalogue SQL in CatalogueSchemaSql.cpp, indexed by version and database type."""

import argparse
import json
import re
from pathlib import Path


def schema_map(versions: dict[str, Path]) -> str:
    """Return the C++ initializer for the SQL in each version directory."""
    rows = ["{\n"]
    for version, directory in versions.items():
        if not re.fullmatch(r"[0-9]+\.[0-9]+", version):
            raise ValueError(f"Expected a major.minor version for {directory}, got {version!r}")
        rows.append(f'  {{"{version}", {{\n')
        for database in ("oracle", "sqlite", "postgres"):
            path = directory / f"{database}_catalogue_schema.sql"
            sql = path.read_text(encoding="utf-8")
            if not sql.strip():
                raise ValueError(f"Empty catalogue schema: {path}")

            # Consumers execute statements separately, splitting at semicolons even inside comments.
            lines = sql.splitlines(keepends=True)
            for line_number, line in enumerate(lines, start=1):
                if "--" in line:
                    raise ValueError(
                        f"{path}:{line_number}: assembled catalogue SQL must not contain '--', "
                        "including inside string literals. Strip SQL line comments during schema assembly."
                    )

            literals = "\n      ".join(json.dumps(line, ensure_ascii=False) for line in lines)
            rows.append(f'    {{"{database}", {literals}}},\n')
        rows.append("  }},\n")
    rows.append("}")
    return "".join(rows)


def generate_source(
    template: Path, output: Path, current_version: str, current_sql_dir: Path, schema_dirs: list[Path]
) -> None:
    versions = {directory.name: directory for directory in schema_dirs}
    versions[current_version] = current_sql_dir

    contents = template.read_text(encoding="utf-8")
    for placeholder in ("@schema_map@", "@current_version@"):
        if contents.count(placeholder) != 1:
            raise ValueError(f"Expected one {placeholder} placeholder in {template}")
    contents = contents.replace("@current_version@", current_version)
    source = contents.replace("@schema_map@", schema_map(versions))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(source, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--current-version", required=True, help="Default catalogue version, e.g. 15.0.")
    parser.add_argument(
        "--current-sql-dir",
        required=True,
        type=Path,
        help="Directory containing the current SQL files for Oracle, SQLite and PostgreSQL, "
        "normally <build>/lib/cpp/cta-catalogue-embedded-schema/cta-catalogue-schema.",
    )
    parser.add_argument(
        "template", type=Path, help="Path to lib/cpp/cta-catalogue-embedded-schema/src/CatalogueSchemaSql.cpp.in."
    )
    parser.add_argument("output", type=Path, help="Where to write CatalogueSchemaSql.cpp.")
    parser.add_argument(
        "schema_dirs",
        nargs="*",
        type=Path,
        metavar="version_dir",
        help="Additional schema directories named major.minor, e.g. lib/schemas/cta-catalogue-schema/14.0.",
    )
    args = parser.parse_args()
    try:
        generate_source(args.template, args.output, args.current_version, args.current_sql_dir, args.schema_dirs)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
