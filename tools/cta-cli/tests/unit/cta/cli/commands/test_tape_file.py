# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the file selection options of the tape file commands."""

from collections.abc import Callable
from unittest.mock import MagicMock

import pytest
from click.testing import Result
from cta.cli.commands.tape_file import delete, list_command

DISK_FILE_ARGS = ["--disk-instance", "eos", "--disk-file-id", "42"]


@pytest.mark.parametrize("disk_args", [DISK_FILE_ARGS, DISK_FILE_ARGS[:2], DISK_FILE_ARGS[2:]])
@pytest.mark.parametrize("extra_args", [[], ["--vid", "V00001"]])
def test_list_rejects_archive_id_with_disk_options(
    invoke: Callable[..., Result], cta_client: MagicMock, disk_args: list[str], extra_args: list[str]
) -> None:
    result = invoke(list_command, ["--archive-id", "1", *disk_args, *extra_args])

    assert result.exit_code == 2
    assert "mutually exclusive" in result.output
    assert not cta_client.tape_file.mock_calls


@pytest.mark.parametrize("disk_args", [DISK_FILE_ARGS[:2], DISK_FILE_ARGS[2:]])
def test_list_requires_disk_options_together(
    invoke: Callable[..., Result], cta_client: MagicMock, disk_args: list[str]
) -> None:
    result = invoke(list_command, [*disk_args, "--vid", "V00001"])

    assert result.exit_code == 2
    assert "must be used together" in result.output
    assert not cta_client.tape_file.mock_calls


def test_list_accepts_disk_file_id_with_vid(invoke: Callable[..., Result], cta_client: MagicMock) -> None:
    cta_client.tape_file.list.return_value = iter(())

    result = invoke(list_command, [*DISK_FILE_ARGS, "--vid", "V00001"])

    assert result.exit_code == 0, result.output
    cta_client.tape_file.list.assert_called_once_with(vid="V00001", disk_file_ids=("42",), disk_instance_name="eos")


def test_delete_rejects_archive_id_with_disk_file_id(invoke: Callable[..., Result], cta_client: MagicMock) -> None:
    result = invoke(delete, ["V00001", "--archive-id", "1", *DISK_FILE_ARGS, "--reason", "test"])

    assert result.exit_code == 2
    assert "mutually exclusive" in result.output
    cta_client.tape_file.delete.assert_not_called()
