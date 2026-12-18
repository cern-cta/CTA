# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Validate assembled SQL before it is embedded in the catalogue library."""

import subprocess
import sys
from pathlib import Path

import pytest

GENERATOR = Path(__file__).resolve().parents[1] / "generate_catalogue_schemas.py"
TEMPLATE = GENERATOR.parents[2] / "lib/cpp/cta-catalogue-embedded-schema/src/CatalogueSchemaSql.cpp.in"
DATABASES = ("oracle", "postgres", "sqlite")


@pytest.fixture
def schema_inputs(tmp_path: Path) -> tuple[Path, Path]:
    current = tmp_path / "current"
    historical = tmp_path / "14.0"
    for directory in (current, historical):
        directory.mkdir()
        for database in DATABASES:
            (directory / f"{database}_catalogue_schema.sql").write_text(
                "CREATE TABLE example (value INTEGER);\n", encoding="utf-8"
            )
    return current, historical


def generate(current: Path, historical: Path, output: Path) -> subprocess.CompletedProcess[str]:
    # The executable and arguments are controlled test fixtures.
    return subprocess.run(  # noqa: S603
        [
            sys.executable,
            str(GENERATOR),
            "--current-version",
            "15.0",
            "--current-sql-dir",
            str(current),
            str(TEMPLATE),
            str(output),
            str(historical),
        ],
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize("version", ["current", "historical"])
@pytest.mark.parametrize("database", DATABASES)
@pytest.mark.parametrize("sql", ["-- comment; with a semicolon", "SELECT 1; -- comment", "SELECT 'a--b';"])
def test_rejects_double_hyphen(
    schema_inputs: tuple[Path, Path], tmp_path: Path, version: str, database: str, sql: str
) -> None:
    current, historical = schema_inputs
    directory = current if version == "current" else historical
    source = directory / f"{database}_catalogue_schema.sql"
    source.write_text("\n" + sql + "\n", encoding="utf-8")
    output = tmp_path / "CatalogueSchemaSql.cpp"
    output.write_text("previous generated output", encoding="utf-8")

    result = generate(current, historical, output)

    assert result.returncode != 0
    assert f"{source}:2:" in result.stderr
    assert "must not contain '--'" in result.stderr
    assert output.read_text(encoding="utf-8") == "previous generated output"


def test_accepts_sql_without_comments(schema_inputs: tuple[Path, Path], tmp_path: Path) -> None:
    current, historical = schema_inputs
    source = current / "postgres_catalogue_schema.sql"
    source.write_text("SELECT 3 - 1;\nSELECT 'a-b';\n", encoding="utf-8")
    output = tmp_path / "CatalogueSchemaSql.cpp"

    result = generate(current, historical, output)

    assert result.returncode == 0, result.stderr
    generated = output.read_text(encoding="utf-8")
    assert '"14.0"' in generated
    assert '"15.0"' in generated
    assert "SELECT 3 - 1;\\n" in generated
    assert "SELECT 'a-b';\\n" in generated
