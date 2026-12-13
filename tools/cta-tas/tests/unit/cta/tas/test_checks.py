# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the alert evaluation and the session row mapping."""

from datetime import UTC, datetime, timedelta

import pytest
from cta.tas.checks import scan
from cta.tas.config import AlertConfig, AlertType, ResourceType, TasConfig
from cta.tas.models import TapeSession

T0 = datetime(2026, 1, 1, tzinfo=UTC)


def session(
    minute: int,
    *,
    vid: str = "V1",
    drive_name: str = "D1",
    status: str = "failure",
    errors: dict[str, int] | None = None,
    attempted: bool = True,
) -> TapeSession:
    return TapeSession(
        time=T0 + timedelta(minutes=minute),
        mount_id=str(minute),
        vid=vid,
        drive_name=drive_name,
        status=status,
        mount_attempted=attempted,
        errors=errors or {},
    )


def alert_config(
    alert_type: AlertType = "consecutive_failures",
    resource_type: ResourceType = "tape",
    failures: int = 3,
    units: int = 1,
    error_names: list[str] | None = None,
) -> AlertConfig:
    return AlertConfig(
        name="j",
        type=alert_type,
        resource_type=resource_type,
        matching_sessions_threshold=failures,
        distinct_counterpart_ids_threshold=units,
        error_names=error_names or [],
    )


def test_consecutive_failures_raise_with_newest_first():
    sessions = [session(0, drive_name="D1"), session(1, drive_name="D2"), session(2, drive_name="D3")]
    [alert] = scan(sessions, [alert_config(units=3)])
    assert (alert.type, alert.resource_type, alert.resource_id) == ("consecutive_failures", "tape", "V1")
    assert alert.mount_ids == ["2", "1", "0"]
    assert alert.counterpart_ids == ["D3", "D2", "D1"]


def test_consecutive_failures_reset_by_success():
    sessions = [session(0), session(1), session(2, status="success"), session(3)]
    assert scan(sessions, [alert_config()]) == []


def test_consecutive_failures_detected_before_later_success():
    sessions = [session(0), session(1), session(2), session(3, status="success")]
    assert len(scan(sessions, [alert_config()])) == 1


def test_consecutive_failures_report_newest_full_run():
    sessions = [*(session(i) for i in range(3)), session(3, status="success"), *(session(i) for i in range(4, 8))]
    [alert] = scan(sessions, [alert_config()])
    assert alert.mount_ids == ["7", "6", "5", "4"]


def test_failures_without_mount_attempt_are_ignored():
    sessions = [session(0), session(1, attempted=False), session(2)]
    assert scan(sessions, [alert_config()]) == []


def test_distinct_counterpart_ids_threshold():
    sessions = [session(0), session(1), session(2)]
    assert scan(sessions, [alert_config(units=2)]) == []


def test_drive_resource_type_groups_by_drive():
    sessions = [session(0, vid="A"), session(1, vid="B"), session(2, vid="C", drive_name="D2")]
    [alert] = scan(sessions, [alert_config(resource_type="drive", failures=2, units=2)])
    assert (alert.resource_id, alert.counterpart_ids) == ("D1", ["B", "A"])


def test_mount_count_counts_every_session():
    sessions = [session(i, status="success" if i % 2 else "failure") for i in range(4)]
    assert scan(sessions, [alert_config(alert_type="mount_count", failures=5)]) == []
    assert len(scan(sessions, [alert_config(alert_type="mount_count", failures=4)])) == 1


def test_errors_check_matches_named_counters_only():
    names = ["Error_tapePositionForRead"]
    sessions = [
        session(0, errors={"Error_tapePositionForRead": 1}),
        session(1, errors={"Error_tapeLoad": 1}),
        session(2, errors={"Error_tapePositionForRead": 2}),
    ]
    [alert] = scan(sessions, [alert_config(alert_type="errors", failures=2, error_names=names)])
    assert alert.mount_ids == ["2", "0"]


def test_already_raised_and_one_alert_per_resource():
    sessions = [session(i) for i in range(6)]
    assert len(scan(sessions, [alert_config()])) == 1
    assert scan(sessions, [alert_config()], already_raised={("j", "tape", "V1")}) == []


def test_session_from_row():
    row = {
        "time": T0,
        "vid": "V1",
        "drive_name": "D1",
        "instance": "production",
        "status": "failure",
        "fields": {"mountId": 42, "mountAttempted": "0", "Error_tapeLoad": 1, "Error_tapeFlush": 0, "filesCount": 3},
    }
    s = TapeSession.from_row(row)
    assert (s.mount_id, s.instance, s.vid, s.drive_name, s.mount_attempted, s.errors) == (
        "42",
        "production",
        "V1",
        "D1",
        False,
        {"Error_tapeLoad": 1},
    )
    assert TapeSession.from_row({"time": T0, "drive_name": "D1", "fields": {}}).mount_attempted


@pytest.mark.parametrize(
    ("alerts", "message"),
    [
        ([AlertConfig(name="a", type="errors", resource_type="tape")], "error_names"),
        ([AlertConfig(name="a", type="bogus", resource_type="tape")], "unknown type"),  # type: ignore[arg-type]
        ([AlertConfig(name="a", type="mount_count", resource_type="robot")], "unknown resource_type"),  # type: ignore[arg-type]
        ([AlertConfig(name="a", type="mount_count", resource_type="tape")] * 2, "Duplicate"),
    ],
)
def test_config_validation(alerts: list[AlertConfig], message: str):
    with pytest.raises(ValueError, match=message):
        TasConfig(instance_filter="i", alerts=alerts).validate()


def test_instance_filter_is_optional_but_not_empty():
    assert TasConfig().validate().instance_filter is None
    with pytest.raises(ValueError, match="must not be empty"):
        TasConfig(instance_filter="").validate()
