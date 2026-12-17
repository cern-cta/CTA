# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check shortcut handling without invoking hardware operations."""

import click
import pytest
from cta.cli.commands.drive import drive
from cta.cli.commands.tape import tape
from cta.cli.commands.workflow import workflow
from cta.cli.main import cta, load_commands


@pytest.mark.parametrize(
    ("group", "removed"),
    [(drive, "m u t s"), (tape, "m u c la im ex"), (workflow, "del")],
)
def test_removed_action_aliases(group: click.Group, removed: str) -> None:
    ctx = click.Context(group)
    for alias in removed.split():
        assert group.get_command(ctx, alias) is None


def test_flags_are_unique_and_sensitive_options_are_long_only() -> None:
    load_commands("cta.cli.commands")

    def check(ctx: click.Context) -> None:
        command = ctx.command
        long_only = {"--force", "--dirty", "--clean"}
        if ctx.command_path in {"cta drive up", "cta drive down"}:
            long_only.add("--local")
        if ctx.command_path in {"cta drive unmount", "cta tape import"}:
            long_only.add("--all")

        seen: set[str] = set()
        for option in command.get_params(ctx):
            if not isinstance(option, click.Option):
                continue
            flags = option.opts + option.secondary_opts
            for flag in flags:
                assert flag not in seen, f"{ctx.command_path} declares {flag} twice"
                seen.add(flag)

            if long_only.intersection(flags):
                assert all(flag.startswith("--") for flag in flags), (ctx.command_path, flags)

        if isinstance(command, click.Group):
            for name, child in command.commands.items():
                check(click.Context(child, info_name=name, parent=ctx))

    check(click.Context(cta, info_name=cta.name, **cta.context_settings))
