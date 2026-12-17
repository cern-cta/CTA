# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Regression tests for physical library updates."""

from collections.abc import Callable
from unittest.mock import MagicMock

from click.testing import Result
from cta.cli.commands.physical_library import update


def test_update_slot_counts(invoke: Callable[..., Result], cta_client: MagicMock) -> None:
    result = invoke(
        update,
        [
            "LIB01",
            "--nb-physical-cartridge-slots",
            "10000",
            "--nb-available-cartridge-slots",
            "9500",
            "--nb-physical-drive-slots",
            "40",
        ],
    )

    assert result.exit_code == 0, result.output
    cta_client.physical_library.update.assert_called_once_with(
        "LIB01",
        gui_url=None,
        webcam_url=None,
        location=None,
        physical_cartridge_slots=10000,
        available_cartridge_slots=9500,
        physical_drive_slots=40,
        comment=None,
    )
