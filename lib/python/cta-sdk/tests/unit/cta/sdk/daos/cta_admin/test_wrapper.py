# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import subprocess
from collections.abc import Callable
from unittest.mock import MagicMock, patch

import pytest
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.exceptions import BackendError, ResourceConflictError, ResourceNotFoundError, UserError


def _completed(stdout: str = "", stderr: str = "", returncode: int = 0) -> subprocess.CompletedProcess[str]:
    return subprocess.CompletedProcess(["cta-admin"], returncode, stdout, stderr)


@pytest.fixture
def wrapper() -> CtaAdminWrapper:
    return CtaAdminWrapper("cta-admin")


COMMANDS: list[Callable[[CtaAdminWrapper], object]] = [
    lambda w: w.create("tapepool", "tp1", {"comment": "c"}),
    lambda w: w.update("tapepool", "tp1", {"comment": "c"}),
    lambda w: w.delete("tapepool", "tp1"),
    lambda w: w.get("tapepool", "tp1"),
    lambda w: w.list("tapepool"),
    lambda w: w.put_up("drive", "d1"),
    lambda w: w.put_down("drive", "d1"),
    lambda w: w.reclaim("tape", "V1"),
]


class TestExitCodes:
    @pytest.mark.parametrize("command", COMMANDS)
    def test_exit_code_2_is_user_error(self, wrapper: CtaAdminWrapper, command: Callable[[CtaAdminWrapper], object]):
        with (
            patch("subprocess.run", return_value=_completed(stderr="bad argument", returncode=2)),
            pytest.raises(UserError) as exc_info,
        ):
            command(wrapper)
        assert exc_info.value.return_code == 2
        assert "bad argument" in str(exc_info.value)

    @pytest.mark.parametrize("command", COMMANDS)
    def test_other_exit_code_is_backend_error(
        self, wrapper: CtaAdminWrapper, command: Callable[[CtaAdminWrapper], object]
    ):
        with (
            patch("subprocess.run", return_value=_completed(stderr="boom", returncode=1)),
            pytest.raises(BackendError) as exc_info,
        ):
            command(wrapper)
        assert not isinstance(exc_info.value, UserError)
        assert exc_info.value.return_code == 1

    def test_user_error_is_a_backend_error(self):
        assert issubclass(UserError, BackendError)

    def test_streaming_exit_code_2_is_user_error(self, wrapper: CtaAdminWrapper):
        proc = MagicMock(returncode=2)
        proc.stdout = iter([])
        proc.communicate.return_value = ("", "bad argument")
        with patch("subprocess.Popen") as popen:
            popen.return_value.__enter__.return_value = proc
            with pytest.raises(UserError):
                list(wrapper.iter("tapepool"))

    def test_streaming_other_exit_code_is_backend_error(self, wrapper: CtaAdminWrapper):
        proc = MagicMock(returncode=1)
        proc.stdout = iter([])
        proc.communicate.return_value = ("", "boom")
        with patch("subprocess.Popen") as popen:
            popen.return_value.__enter__.return_value = proc
            with pytest.raises(BackendError) as exc_info:
                list(wrapper.iter("tapepool"))
        assert not isinstance(exc_info.value, UserError)


class TestGet:
    def test_empty_result_is_not_found(self, wrapper: CtaAdminWrapper):
        with patch("subprocess.run", return_value=_completed(stdout="")), pytest.raises(ResourceNotFoundError):
            wrapper.get("tapepool", "tp1")

    def test_several_records_are_a_conflict(self, wrapper: CtaAdminWrapper):
        with (
            patch("subprocess.run", return_value=_completed(stdout='{"name": "a"}\n{"name": "b"}\n')),
            pytest.raises(ResourceConflictError) as exc_info,
        ):
            wrapper.get("tapepool", "tp1")
        assert exc_info.value.match_count == 2

    def test_single_record(self, wrapper: CtaAdminWrapper):
        with patch("subprocess.run", return_value=_completed(stdout='{"name": "a"}\n')):
            assert wrapper.get("tapepool", "tp1") == {"name": "a"}
