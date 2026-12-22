# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check that the source schemas and generated bundle enforce the same logging rules.

The validator fixture checks representative records against both forms of the
schema. Add tests for new validation patterns or regressions. Adding an event
that follows an existing pattern does not require a dedicated unit test.

The system test test_log_schema_correctness validates records from running
services and checks which events occurred.
"""

import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from lib.schemas.logging.scripts.bundle_logging_schema import bundle

DIRECTORY = Path(__file__).resolve().parents[1]
ENTRY = DIRECTORY / "cta-logging.schema.json"
PROGRAMS = ["cta-admin-api", "cta-maintd", "cta-rmcd", "cta-taped", "cta-workflow-api"]
SCHEMA = bundle(ENTRY)
VERSION = SCHEMA["$defs"]["common"]["properties"]["log_schema_version"]["const"]


@pytest.fixture(scope="module", params=["source", "bundle"])
def validator(request: pytest.FixtureRequest) -> Draft202012Validator:
    if request.param == "bundle":
        Draft202012Validator.check_schema(SCHEMA)
        return Draft202012Validator(SCHEMA)
    registry = Registry()
    for path in DIRECTORY.glob("*.schema.json"):
        schema = json.loads(path.read_text())
        Draft202012Validator.check_schema(schema)
        registry = registry.with_resource(path.as_uri(), Resource.from_contents(schema))
    return Draft202012Validator({"$ref": ENTRY.as_uri()}, registry=registry)


def record(program: str) -> dict[str, Any]:
    """Build a minimal valid record so removing any field should make it invalid."""
    entry = {
        "program": program,
        "epoch_time": 1760000000.125,
        "local_time": "2025-10-09T08:53:20+0000",
        "hostname": "host",
        "log_level": "INFO",
        "pid": 1,
        "tid": 2,
        "message": "test",
        "log_schema_version": VERSION,
    }
    if program == "cta-taped":
        entry["tapeDrive"] = "drive1"
    return entry


def test_emitted_version() -> None:
    """Check that the version in the C++ source template matches the schema."""
    template = DIRECTORY.parents[1] / "cpp/cta-version/src/version.cpp.in"
    assert f'LOG_SCHEMA_VERSION[] = "{VERSION}"' in template.read_text()


@pytest.mark.parametrize("program", PROGRAMS)
def test_common_fields(validator: Draft202012Validator, program: str) -> None:
    entry = record(program)
    validator.validate(entry)
    validator.validate(dict(entry, event_name="program_started"))
    for field in entry:
        assert not validator.is_valid({k: v for k, v in entry.items() if k != field})
    assert not validator.is_valid(dict(entry, event_name="unknown"))
    assert not validator.is_valid(dict(entry, pid="1"))


@pytest.mark.parametrize("program", PROGRAMS)
def test_drive_events(validator: Draft202012Validator, program: str) -> None:
    """Both the admin API and tape daemon can put a drive down. Only the admin API can put it up."""
    entry = dict(record(program), tapeDrive="drive1")
    assert validator.is_valid(dict(entry, event_name="putting_tape_drive_down")) == (
        program in {"cta-admin-api", "cta-taped"}
    )
    assert validator.is_valid(dict(entry, event_name="putting_tape_drive_up")) == (program == "cta-admin-api")


def test_event_requirements(validator: Draft202012Validator) -> None:
    assert not validator.is_valid(record("unknown"))
    for event in ("putting_tape_drive_down", "putting_tape_drive_up"):
        assert not validator.is_valid(dict(record("cta-admin-api"), event_name=event))
    assert not validator.is_valid(dict(record("cta-taped"), event_name="tape_session_finished"))


@pytest.mark.parametrize(
    ("event", "sample"),
    [
        ("tape_mount_statistics", {"mountTotalReadBytesProcessed": 4096, "mountTotalNonMediumErrorCounts": 0}),
        ("tape_drive_statistics", {"mountReadEfficiencyPrct": 99.5, "mountTotalReadRetries": 1}),
        ("tape_volume_statistics", {"volumeManufacturingDate": 20260101, "validity": 1}),
    ],
)
def test_scsi_statistics(validator: Draft202012Validator, event: str, sample: dict[str, float]) -> None:
    """Statistics events require shared context and validate each metric when present."""
    context = {
        "mountId": "123",
        "tapeVid": "V00001",
        "tapePool": "pool",
        "vo": "test",
        "thread": "TapeRead",
        "driveManufacturer": "IBM",
        "driveType": "3592",
        "firmwareVersion": "123A",
        "serialNumber": "123456",
    }
    base = {**record("cta-taped"), **context, "event_name": event}
    validator.validate(base)
    metrics = SCHEMA["$defs"]["cta-taped"]["$defs"][event]["properties"]
    for metric in metrics:
        value = 99.5 if metric.endswith("Prct") else 1
        entry = {**base, metric: value}
        if "Write" in metric:
            entry["thread"] = "TapeWrite"
        validator.validate(entry)
        assert not validator.is_valid({**entry, metric: str(value)})
        if not metric.endswith("Prct"):
            assert not validator.is_valid({**entry, metric: -1})

    entry = {**base, **sample}
    validator.validate(entry)
    for field in context:
        assert not validator.is_valid({k: v for k, v in entry.items() if k != field})
