# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Regression tests for the tape commands."""

import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner
from cta.cli.commands import tape as tape_commands
from cta.cli.config import AppConfig
from cta.cli.context import AppContext
from cta.sdk.client.protocol import CtaClient
from cta.sdk.models import VerificationStatus


@pytest.mark.parametrize("source", ["vid", "file", "pool"])
def test_label_moves_each_selected_tape(source: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    client = MagicMock(spec=CtaClient)
    tape = SimpleNamespace(vid="V00001", physical_library_name="LIB")
    client.tape.get.return_value = tape
    client.tape.list.return_value = [tape]
    library = MagicMock()
    library.name = "LIB"
    monkeypatch.setattr(tape_commands, "_label_library_for_drive", MagicMock(return_value=library))

    args = ["--drive", "DRIVE", "--dstpool", "destination"]
    if source == "vid":
        args.append(tape.vid)
    elif source == "file":
        tape_list = tmp_path / "tapes.txt"
        tape_list.write_text(f"# Selected tapes\n{tape.vid}\n")
        args.extend(["--file", str(tape_list)])
    else:
        args.extend(["--srcpool", "source"])

    result = CliRunner().invoke(tape_commands.label, args, obj=AppContext(AppConfig(), client))

    assert result.exit_code == 0, result.output
    library.label_tape.assert_called_once_with("DRIVE", tape.vid, old_vid=None, force=False)
    client.tape.update.assert_called_once_with(tape.vid, tape_pool_name="destination")


def test_update_parses_the_verification_status() -> None:
    client = MagicMock(spec=CtaClient)
    status = '{"date": 1700000000, "status": "finished", "files_submitted": 3, "files_verified": 2, "files_failed": 1}'

    result = CliRunner().invoke(
        tape_commands.update, ["V00001", "--verification-status", status], obj=AppContext(AppConfig(), client)
    )

    assert result.exit_code == 0, result.output
    verification_status = client.tape.update.call_args.kwargs["verification_status"]
    assert verification_status == VerificationStatus(datetime.fromtimestamp(1700000000, tz=UTC), "finished", 3, 2, 1)
    assert json.loads(verification_status.to_json()) == json.loads(status)


def test_update_rejects_an_invalid_verification_status() -> None:
    client = MagicMock(spec=CtaClient)

    result = CliRunner().invoke(
        tape_commands.update, ["V00001", "--verification-status", '{"date": 1}'], obj=AppContext(AppConfig(), client)
    )

    assert result.exit_code != 0
    assert "Invalid verification status" in result.output
    client.tape.update.assert_not_called()


@pytest.mark.parametrize(("flag", "dirty"), [("--dirty", True), ("--clean", False)])
def test_update_with_comment_and_dirty_flag(flag: str, dirty: bool) -> None:
    with tape_commands.update.make_context("update", ["V00001", flag, "-c", "note"]) as ctx:
        assert ctx.params["dirty"] is dirty
        assert ctx.params["comment"] == "note"
