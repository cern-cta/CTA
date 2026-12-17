# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the scan orchestration and the command line."""

import importlib.resources
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner
from cta.common.config import CtaConfigLoader
from cta.sdk.client.admin_grpc import CtaClientGrpc
from cta.sdk.exceptions import BackendError
from cta.sdk.models import TapeState
from cta.tas.actions import CtaAdminAPIs
from cta.tas.cli import main, run_scan
from cta.tas.config import AlertConfig, CtaAdminAPIConfig, CtaAdminAPIsConfig, DatabaseConfig, TasConfig
from cta.tas.models import Alert, AlertRef, TapeSession

T0 = datetime(2026, 1, 1, tzinfo=UTC)
DATABASE = DatabaseConfig(
    host="db",
    port=5432,
    dbname="monitoring",
    user="tas",
    password="**********",  # noqa: S106
    sslmode="disable",
)


class FakeStore:
    def __init__(self, sessions: list[TapeSession], raised: set[AlertRef] | None = None):
        self.sessions = sessions
        self.raised = raised or set()
        self.recorded: list[Alert] = []

    def fetch_sessions(self, hours: int) -> list[TapeSession]:
        return self.sessions

    def fetch_raised_alert_ref(self, hours: int) -> set[AlertRef]:
        return self.raised

    def record_alert(self, alert: Alert) -> None:
        self.recorded.append(alert)


def api_config(namespace: str) -> CtaAdminAPIConfig:
    return CtaAdminAPIConfig(
        scheduler_namespace=namespace,
        endpoint=f"{namespace}.example.org:17017",
        jwt_token_file="/etc/cta/token",  # noqa: S106 - a path
    )


def config(perform_cta_action: bool) -> TasConfig:
    alerts = [
        AlertConfig(
            name=f"consecutive_{resource_type}",
            type="consecutive_failures",
            resource_type=resource_type,
            min_matching_sessions=2,
            perform_cta_action=perform_cta_action,
        )
        for resource_type in ("tape", "drive")
    ]
    cta_admin_apis = CtaAdminAPIsConfig(user=api_config("user"), repack=api_config("repack"))
    return TasConfig(database=DATABASE, instance_filter="test", cta_admin_apis=cta_admin_apis, alerts=alerts).validate()


def failed_sessions(scheduler_namespace: str = "user") -> list[TapeSession]:
    return [
        TapeSession(
            time=T0.replace(minute=i),
            vid="V1",
            drive_name="D1",
            status="failure",
            scheduler_namespace=scheduler_namespace,
        )
        for i in range(2)
    ]


def mock_apis(tape_state: TapeState = TapeState.ACTIVE) -> tuple[CtaAdminAPIs, MagicMock, MagicMock]:
    """Return APIs backed by mocks, with the user and repack mocks."""
    user, repack = MagicMock(), MagicMock()
    user.tape.get.return_value.state = tape_state
    apis = CtaAdminAPIs(user=user, user_scheduler_namespace="user", repack=repack, repack_scheduler_namespace="repack")
    return apis, user, repack


def actions(store: FakeStore) -> list[tuple[str, str, str | None]]:
    return [(a.config.resource_type, a.resource_id, a.action) for a in store.recorded]


def test_run_scan_applies_actions_through_user_api():
    store = FakeStore(failed_sessions())
    apis, user, repack = mock_apis()
    alerts = run_scan(config(perform_cta_action=True), store, apis, dry_run=False)

    assert actions(store) == [("tape", "V1", "tape disabled"), ("drive", "D1", "drive down")]
    assert store.recorded == alerts
    assert user.tape.change_state.call_args.kwargs["state"] is TapeState.DISABLED
    user.drive.down.assert_called_once()
    assert not repack.mock_calls


def test_run_scan_routes_repacking_tapes_and_repack_drives_to_repack_api():
    store = FakeStore(failed_sessions("repack"))
    apis, user, repack = mock_apis(TapeState.REPACKING)
    run_scan(config(perform_cta_action=True), store, apis, dry_run=False)

    assert actions(store) == [("tape", "V1", "tape repacking-disabled"), ("drive", "D1", "drive down")]
    assert repack.tape.change_state.call_args.kwargs["state"] is TapeState.REPACKING_DISABLED
    repack.drive.down.assert_called_once()
    user.tape.change_state.assert_not_called()
    user.drive.down.assert_not_called()


def test_run_scan_leaves_tape_not_active_or_repacking_unchanged():
    store = FakeStore(failed_sessions())
    apis, user, _repack = mock_apis(TapeState.BROKEN)
    run_scan(config(perform_cta_action=True), store, apis, dry_run=False)
    assert store.recorded[0].action is None
    assert store.recorded[0].action_error is None
    user.tape.change_state.assert_not_called()


def test_run_scan_records_unknown_scheduler_namespace():
    store = FakeStore(failed_sessions("other"))
    apis, user, repack = mock_apis()
    run_scan(config(perform_cta_action=True), store, apis, dry_run=False)
    assert "'other'" in (store.recorded[1].action_error or "")
    user.drive.down.assert_not_called()
    repack.drive.down.assert_not_called()


def test_run_scan_records_failed_action():
    store = FakeStore(failed_sessions())
    apis, user, _repack = mock_apis()
    user.tape.change_state.side_effect = BackendError("refused", 1, None)
    run_scan(config(perform_cta_action=True), store, apis, dry_run=False)
    assert store.recorded[0].action is None
    assert "refused" in (store.recorded[0].action_error or "")


def test_run_scan_without_action_or_in_dry_run():
    apis, user, repack = mock_apis()
    store = FakeStore(failed_sessions())
    run_scan(config(perform_cta_action=False), store, apis, dry_run=False)
    assert len(store.recorded) == 2
    assert all(a.action is None for a in store.recorded)

    store = FakeStore(failed_sessions())
    assert len(run_scan(config(perform_cta_action=True), store, apis, dry_run=True)) == 2
    assert store.recorded == []
    assert not user.mock_calls
    assert not repack.mock_calls


def test_single_api_handles_every_action():
    store = FakeStore(failed_sessions("any"))
    user = MagicMock()
    user.tape.get.return_value.state = TapeState.REPACKING
    run_scan(config(perform_cta_action=True), store, CtaAdminAPIs(user=user), dry_run=False)

    assert actions(store) == [("tape", "V1", "tape repacking-disabled"), ("drive", "D1", "drive down")]
    assert user.tape.change_state.call_args.kwargs["state"] is TapeState.REPACKING_DISABLED
    user.drive.down.assert_called_once()


def test_cta_actions_require_complete_api_sections():
    alert = AlertConfig(name="a", type="session_count", resource_type="tape", perform_cta_action=True)
    with pytest.raises(ValueError, match=r"'cta_admin_apis\.user' must set scheduler_namespace, endpoint$"):
        TasConfig(database=DATABASE, alerts=[alert]).validate()

    # The repack API is optional, but must be complete when present.
    assert TasConfig(
        database=DATABASE, cta_admin_apis=CtaAdminAPIsConfig(user=api_config("user")), alerts=[alert]
    ).validate()
    partial_repack = CtaAdminAPIConfig(endpoint="repack.example.org:17017")
    cta_admin_apis = CtaAdminAPIsConfig(user=api_config("user"), repack=partial_repack)
    with pytest.raises(ValueError, match=r"'cta_admin_apis\.repack' must set scheduler_namespace$"):
        TasConfig(database=DATABASE, cta_admin_apis=cta_admin_apis, alerts=[alert]).validate()

    cta_admin_apis = CtaAdminAPIsConfig(user=api_config("user"), repack=api_config("user"))
    with pytest.raises(ValueError, match="different scheduler namespaces"):
        TasConfig(database=DATABASE, cta_admin_apis=cta_admin_apis, alerts=[alert]).validate()

    # Without CTA actions the APIs are not needed.
    assert TasConfig(
        database=DATABASE, alerts=[AlertConfig(name="a", type="session_count", resource_type="tape")]
    ).validate()


def test_api_authentication_is_validated():
    for settings in ({"jwt_token_file": None}, {"auth_method": "kerberos"}, {"auth_method": "SSS"}):
        with pytest.raises(ValueError, match=r"'cta_admin_apis\.user'.*(jwt_token_file|auth_method)"):
            replace(api_config("user"), **settings).validate("user")
    kerberos = replace(api_config("user"), auth_method="kerberos", jwt_token_file=None)
    assert kerberos.validate("user") is kerberos


def test_example_configuration():
    with importlib.resources.path("cta.tas", "cta-tas.example.toml") as file:
        example = CtaConfigLoader(TasConfig).load_from_toml(file).get_safe_config()
    apis = CtaAdminAPIs.from_config(example.cta_admin_apis)
    assert isinstance(apis.user, CtaClientGrpc)
    assert isinstance(apis.repack, CtaClientGrpc)


def test_run_scan_skips_already_raised():
    store = FakeStore(failed_sessions(), raised={AlertRef("consecutive_tape", "tape", "V1")})
    run_scan(config(perform_cta_action=False), store, None, dry_run=False)
    assert [(a.config.resource_type, a.resource_id) for a in store.recorded] == [("drive", "D1")]


def test_cli_reports_invalid_config(tmp_path: Path):
    config_file = tmp_path / "cta-tas.toml"
    config_file.write_text('[[alerts]]\nname = "a"\ntype = "session_errors"\nresource_type = "tape"\n')
    result = CliRunner().invoke(main, ["-C", str(config_file)])
    assert result.exit_code == 1
    assert "'database' must set host, port, dbname, user, password" in result.output


def test_cli_requires_config_file(tmp_path: Path):
    result = CliRunner().invoke(main, ["-C", str(tmp_path / "missing.toml")])
    assert result.exit_code == 1
    assert "does not exist" in result.output
