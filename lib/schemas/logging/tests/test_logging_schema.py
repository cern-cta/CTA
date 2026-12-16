# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator
from referencing import Registry, Resource

from ci.build.bundle_logging_schema import bundle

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
    assert f'LOG_SCHEMA_VERSION[] = "{VERSION}"' in (DIRECTORY.parents[2] / "version.cpp.in").read_text()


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
    entry = dict(record(program), tapeDrive="drive1")
    assert validator.is_valid(dict(entry, event_name="putting_tape_drive_down")) == (
        program in {"cta-admin-api", "cta-taped"}
    )
    assert validator.is_valid(dict(entry, event_name="putting_tape_drive_up")) == (program == "cta-admin-api")


def test_event_requirements(validator: Draft202012Validator) -> None:
    assert not validator.is_valid(record("unknown"))
    for event in ("putting_tape_drive_down", "putting_tape_drive_up"):
        assert not validator.is_valid(dict(record("cta-admin-api"), event_name=event))
    for program in PROGRAMS:
        assert not validator.is_valid(dict(record(program), event_name="tape_session_finished"))


def test_finished_session(validator: Draft202012Validator) -> None:
    entry = dict(
        record("cta-taped"),
        event_name="tape_session_finished",
        logicalLibrary=None,
        mountType="Retrieve",
        status="success",
        tapePool=None,
        tapeVid="ABC123",
        vo=None,
        volReqId=None,
        sessionState=None,
        sessionType="Retrieve",
        wasTapeMounted=True,
        mountTime=1.5,
        positionTime=0,
        waitInstructionsTime=0,
        waitFreeMemoryTime=0,
        waitDataTime=0,
        waitReportingTime=0,
        checksumingTime=0,
        readWriteTime=0,
        flushTime=0,
        unloadTime=0,
        unmountTime=0,
        encryptionControlTime=0,
        transferTime=0,
        totalTime=1.5,
        deliveryTime=0,
        drainingTime=0,
        filesCount=0,
        dataVolume=0,
        headerVolume=0,
        repackFilesCount=0,
        userFilesCount=0,
        verifiedFilesCount=0,
        repackBytesCount=0,
        userBytesCount=0,
        verifiedBytesCount=0,
        payloadTransferSpeedMBps=0,
        driveTransferSpeedMBps=0,
        mountAttempted=1,
    )
    validator.validate(entry)
    assert not validator.is_valid(dict(entry, mountTime=-1))
    assert not validator.is_valid(dict(entry, program="cta-maintd"))
