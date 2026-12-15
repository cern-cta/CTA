# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the derived values in the JSON output of tapes and drives."""

import json
from datetime import timedelta
from typing import Any
from unittest.mock import patch

import pytest
from cta.cli.display.dataclass_formatters.drive import DriveFormatter, EnrichedDriveFormatter
from cta.cli.display.dataclass_formatters.tape import TapeFormatter
from cta.cli.models.drive import EnrichedDrive
from cta.sdk.models import (
    Drive,
    DriveConfig,
    DriveMetadata,
    DriveOperatingState,
    MountType,
    Tape,
    TapeSession,
    TapeSessionState,
)


def _drive(tape_session: TapeSession | None) -> Drive:
    return Drive(
        name="drive_ci",
        logical_library_name="ll",
        host_name="tpsrv01",
        desired_state=DriveOperatingState.UP,
        state=DriveOperatingState.UP,
        state_reason=None,
        device_path="/dev/nst0",
        physical_library_name=None,
        physical_library_slot="",
        tape_session=tape_session,
        state_change_age=timedelta(0),
        config=DriveConfig({}),
        metadata=DriveMetadata(last_refresh_age=timedelta(0), cta_version="6", scheduler_namespace="ci", comment=""),
    )


def _json(obj: Drive) -> dict[str, Any]:
    if isinstance(obj, EnrichedDrive):
        return json.loads(EnrichedDriveFormatter(EnrichedDrive).to_json(obj))
    return json.loads(DriveFormatter(Drive).to_json(obj))


@pytest.mark.parametrize("enriched", [False, True])
def test_drive_json_has_the_session_speed(enriched: bool):
    session = TapeSession(
        id=1,
        vid="V00001",
        tape_pool_name="tp",
        mount_type=MountType.ARCHIVE,
        file_transferred_count=1,
        byte_transferred_count=5000,
        virtual_organization_name="vo",
        state=TapeSessionState.TRANSFERRING,
        duration=timedelta(seconds=10),
    )
    drive = _drive(session)
    content = _json(EnrichedDrive.merge(drive) if enriched else drive)
    assert content["tape_session"]["speed"] == 500


def test_idle_drive_json():
    assert _json(_drive(None))["tape_session"] is None


def test_tape_json_has_the_usage_ratio():
    formatter = TapeFormatter(Tape)
    with patch("cta.cli.display.formatters.asdict", return_value={"vid": "V00001"}):
        tape = type("FakeTape", (), {"usage_ratio": 0.5})()
        assert json.loads(formatter.to_json(tape)) == {"vid": "V00001", "usage_ratio": 0.5}
