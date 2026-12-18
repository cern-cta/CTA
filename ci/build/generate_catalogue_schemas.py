# SPDX-FileCopyrightText: 2022 CERN
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Generate AllCatalogueSchema.hpp from the SQL files listed in catalogue-schemas.txt.

The generated C++ map stores SQL statements by schema version and database type.
"""

import argparse
import json
from pathlib import Path


def schema_map(schema_list: Path) -> str:
    """Return the C++ map initializer for the SQL files listed by CMake."""
    versions: dict[str, list[str]] = {}
    for entry in schema_list.read_text(encoding="utf-8").splitlines():
        version, database, filename = entry.split(" ", 2)
        sql = Path(filename).read_text(encoding="utf-8")
        if not sql.strip():
            raise ValueError(f"Empty catalogue schema: {filename}")

        # Match the SQL in the database-specific C++ constructors, which omit line breaks.
        literals = "\n      ".join(json.dumps(line, ensure_ascii=False) for line in sql.splitlines())
        versions.setdefault(version, []).append(f'    {{"{database}", {literals}}},\n')

    if not versions:
        raise ValueError(f"No catalogue schemas in {schema_list}")

    rows = ["{\n"]
    for version, entries in versions.items():
        rows.append(f'  {{"{version}", {{\n')
        rows.extend(entries)
        rows.append("  }},\n")
    rows.append("}")
    return "".join(rows)


def generate_header(schema_list: Path, template: Path, output: Path) -> None:
    contents = template.read_text(encoding="utf-8")
    if contents.count("@schema_map@") != 1:
        raise ValueError(f"Expected one @schema_map@ placeholder in {template}")
    header = contents.replace("@schema_map@", schema_map(schema_list))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(header, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Example line from catalogue-schemas.txt
  15.0 postgres /build/catalogue/cta-catalogue-schema/postgres_catalogue_schema.sql""",
    )
    parser.add_argument(
        "schema_list",
        type=Path,
        help="Path to <build>/catalogue/catalogue-schemas.txt. "
        "CMake writes one line per SQL file with the version, database (oracle, sqlite or postgres) "
        "and absolute file path separated by spaces.",
    )
    parser.add_argument(
        "template",
        type=Path,
        help="Path to catalogue/AllCatalogueSchema.hpp.in containing the @schema_map@ placeholder.",
    )
    parser.add_argument(
        "output", type=Path, help="Header to write, normally <build>/catalogue/generated/AllCatalogueSchema.hpp."
    )
    args = parser.parse_args()
    try:
        generate_header(args.schema_list, args.template, args.output)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
