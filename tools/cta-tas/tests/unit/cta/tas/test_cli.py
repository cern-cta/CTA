# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the scan orchestration and the command line."""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

from click.testing import CliRunner
from cta.sdk.exceptions import BackendError
from cta.sdk.models import TapeState
from cta.tas.cli import main, run_scan
from cta.tas.config import AlertConfig, ResourceType, TasConfig
from cta.tas.models import Alert, TapeSession

T0 = datetime(2026, 1, 1, tzinfo=UTC)


class FakeStore:
    def __init__(self, sessions: list[TapeSession], raised: set[tuple[str, ResourceType, str]] | None = None):
        self.sessions = sessions
        self.raised = raised or set()
        self.recorded: list[Alert] = []

    def fetch_sessions(self, hours: int) -> list[TapeSession]:
        return self.sessions

    def fetch_raised_alert_ref(self, hours: int) -> set[tuple[str, ResourceType, str]]:
        return self.raised

    def record_alert(self, alert: Alert) -> None:
        self.recorded.append(alert)


def config(perform_cta_action: bool) -> TasConfig:
    alerts = [
        AlertConfig(
            name=f"consecutive_{resource_type}",
            type="consecutive_failures",
            resource_type=resource_type,
            matching_sessions_threshold=2,
            perform_cta_action=perform_cta_action,
        )
        for resource_type in ("tape", "drive")
    ]
    return TasConfig(instance_filter="test", alerts=alerts).validate()


def failures() -> list[TapeSession]:
    return [TapeSession(time=T0.replace(minute=i), vid="V1", drive_name="D1", status="failure") for i in range(2)]


def test_run_scan_applies_actions_and_records():
    store, client = FakeStore(failures()), MagicMock()
    alerts = run_scan(config(perform_cta_action=True), store, client, dry_run=False)

    assert [(a.resource_type, a.resource_id, a.action) for a in store.recorded] == [
        ("tape", "V1", "tape disabled"),
        ("drive", "D1", "drive down"),
    ]
    assert store.recorded == alerts
    client.tape.change_state.assert_called_once()
    assert client.tape.change_state.call_args.kwargs["state"] is TapeState.DISABLED
    client.drive.down.assert_called_once()


def test_run_scan_records_failed_action():
    store, client = FakeStore(failures()), MagicMock()
    client.tape.change_state.side_effect = BackendError("refused", 1, None)
    run_scan(config(perform_cta_action=True), store, client, dry_run=False)
    assert store.recorded[0].action is None
    assert "refused" in (store.recorded[0].action_error or "")


def test_run_scan_without_action_or_in_dry_run():
    client = MagicMock()
    store = FakeStore(failures())
    run_scan(config(perform_cta_action=False), store, client, dry_run=False)
    assert len(store.recorded) == 2
    assert all(a.action is None for a in store.recorded)

    store = FakeStore(failures())
    assert len(run_scan(config(perform_cta_action=True), store, client, dry_run=True)) == 2
    assert store.recorded == []
    client.assert_not_called()
    assert not client.mock_calls


def test_run_scan_skips_already_raised():
    store = FakeStore(failures(), raised={("consecutive_tape", "tape", "V1")})
    run_scan(config(perform_cta_action=False), store, None, dry_run=False)
    assert [(a.resource_type, a.resource_id) for a in store.recorded] == [("drive", "D1")]


def test_cli_reports_invalid_config(tmp_path: Path):
    config_file = tmp_path / "cta-tas.toml"
    config_file.write_text('[[alerts]]\nname = "a"\ntype = "errors"\nresource_type = "tape"\n')
    result = CliRunner().invoke(main, ["-C", str(config_file)])
    assert result.exit_code == 1
    assert "error_names" in result.output


def test_cli_requires_config_file(tmp_path: Path):
    result = CliRunner().invoke(main, ["-C", str(tmp_path / "missing.toml")])
    assert result.exit_code == 1
    assert "does not exist" in result.output
