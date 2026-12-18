# SPDX-FileCopyrightText: 2022 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Generate CatalogueSchemaSql.cpp from the SQL files listed in catalogue-schemas.txt.

The generated C++ map stores SQL statements by schema version and database type.
"""

import argparse
import json
from pathlib import Path


def schema_map(schema_list: Path, current_version: str) -> str:
    """Return the C++ map initializer for the SQL files listed by CMake."""
    versions: dict[str, list[str]] = {}
    for entry in schema_list.read_text(encoding="utf-8").splitlines():
        version, database, filename = entry.split(" ", 2)
        sql = Path(filename).read_text(encoding="utf-8")
        if not sql.strip():
            raise ValueError(f"Empty catalogue schema: {filename}")

        # Preserve the SQL returned by earlier CTA releases, which omitted line breaks.
        literals = "\n      ".join(json.dumps(line, ensure_ascii=False) for line in sql.splitlines())
        versions.setdefault(version, []).append(f'    {{"{database}", {literals}}},\n')

    if current_version not in versions:
        raise ValueError(f"Missing current schema version {current_version} in {schema_list}")

    rows = ["{\n"]
    for version, entries in versions.items():
        rows.append(f'  {{"{version}", {{\n')
        rows.extend(entries)
        rows.append("  }},\n")
    rows.append("}")
    return "".join(rows)


def generate_source(schema_list: Path, template: Path, output: Path, current_version: str) -> None:
    contents = template.read_text(encoding="utf-8")
    for placeholder in ("@schema_map@", "@current_version@"):
        if contents.count(placeholder) != 1:
            raise ValueError(f"Expected one {placeholder} placeholder in {template}")
    contents = contents.replace("@current_version@", current_version)
    source = contents.replace("@schema_map@", schema_map(schema_list, current_version))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(source, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Example line from catalogue-schemas.txt
  15.0 postgres /build/catalogue/schema/cta-catalogue-schema/postgres_catalogue_schema.sql""",
    )
    parser.add_argument("--current-version", required=True, help="Version to use when creating a catalogue without -v.")
    parser.add_argument(
        "schema_list",
        type=Path,
        help="Path to <build>/catalogue/schema/catalogue-schemas.txt. "
        "CMake writes one line per SQL file with the version, database (oracle, sqlite or postgres) "
        "and absolute file path separated by spaces.",
    )
    parser.add_argument(
        "template",
        type=Path,
        help="Path to catalogue/schema/CatalogueSchemaSql.cpp.in with the SQL map and version placeholders.",
    )
    parser.add_argument(
        "output",
        type=Path,
        help="C++ source to write, normally <build>/catalogue/schema/generated/CatalogueSchemaSql.cpp.",
    )
    args = parser.parse_args()
    try:
        generate_source(args.schema_list, args.template, args.output, args.current_version)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
