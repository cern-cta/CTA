# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check shortcut handling without invoking hardware operations."""

import click
import pytest
from cta.cli.commands.drive import drive
from cta.cli.commands.tape import tape
from cta.cli.commands.workflow import workflow
from cta.cli.context import EXTRA_TPSRV


@pytest.mark.parametrize(
    ("group", "removed"),
    [(drive, "m u t s"), (tape, "m u c la im ex"), (workflow, "del")],
)
def test_removed_action_aliases(group: click.Group, removed: str) -> None:
    ctx = click.Context(group)
    for alias in removed.split():
        assert group.get_command(ctx, alias) is None


def test_sensitive_options_require_full_names() -> None:
    cases = [(drive, "down", "--force"), (drive, "delete", "--force"), (tape, "update", "--dirty")]
    if EXTRA_TPSRV:
        cases.extend(
            [
                (drive, "up", "--local"),
                (drive, "down", "--local"),
                (drive, "unmount", "--all"),
                (tape, "import", "--all"),
                (tape, "label", "--force"),
            ]
        )

    for group, name, flag in cases:
        option = next(p for p in group.commands[name].params if flag in p.opts)
        assert option.opts == [flag]
        assert option.secondary_opts == (["--clean"] if flag == "--dirty" else [])
