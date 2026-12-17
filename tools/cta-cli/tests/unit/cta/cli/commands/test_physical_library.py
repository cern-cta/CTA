# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Regression tests for physical library updates."""

from collections.abc import Callable
from unittest.mock import MagicMock

from click.testing import Result
from cta.cli.commands.physical_library import update


def test_update_physical_drive_slots(invoke: Callable[..., Result], cta_client: MagicMock) -> None:
    result = invoke(update, ["LIB01", "--nb-physical-drive-slots", "40"])

    assert result.exit_code == 0, result.output
    update_call = cta_client.physical_library.update
    update_call.assert_called_once()
    assert update_call.call_args.args == ("LIB01",)
    assert update_call.call_args.kwargs["physical_drive_slots"] == 40
