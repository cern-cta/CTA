# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the file selection options of the recycle bin commands."""

from collections.abc import Callable
from unittest.mock import MagicMock

import click
import pytest
from click.testing import Result
from cta.cli.commands.recycle_bin_tape_file import get, get_all_copies, list_command


@pytest.mark.parametrize("timestamp", [0, 1700000000])
@pytest.mark.parametrize("bound", ["min", "max"])
def test_list_accepts_a_deletion_time_alone(
    invoke: Callable[..., Result], cta_client: MagicMock, bound: str, timestamp: int
) -> None:
    cta_client.recycle_bin_tape_file.list.return_value = iter(())

    result = invoke(list_command, [f"--{bound}-deletion-time", str(timestamp)])

    assert result.exit_code == 0, result.output
    cta_client.recycle_bin_tape_file.list.assert_called_once_with(**{f"{bound}_deletion_time": timestamp})


@pytest.mark.parametrize("args", [[], ["--copy-number", "1"]])
def test_list_requires_a_search_option(invoke: Callable[..., Result], cta_client: MagicMock, args: list[str]) -> None:
    result = invoke(list_command, args)

    assert result.exit_code == 2
    assert "You must specify one of" in result.output
    cta_client.recycle_bin_tape_file.list.assert_not_called()


@pytest.mark.parametrize("disk_args", [["--disk-id", "42"], ["--disk-instance", "eos"]])
@pytest.mark.parametrize(("command", "extra_args"), [(get, ["--vid", "V00001"]), (get_all_copies, [])])
def test_archive_id_excludes_disk_options(
    invoke: Callable[..., Result],
    cta_client: MagicMock,
    command: click.Command,
    extra_args: list[str],
    disk_args: list[str],
) -> None:
    result = invoke(command, ["--archive-id", "1", *disk_args, *extra_args])

    assert result.exit_code == 2
    assert "mutually exclusive" in result.output
    assert not cta_client.recycle_bin_tape_file.mock_calls
