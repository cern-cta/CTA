# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Click groups with aliases and shared global options."""

from typing import Any, override

import click

from .options import GLOBAL_OPTIONS, CtaCommand


class ClickAliasedGroup(click.Group):
    """Resolve command and group aliases and display them beside canonical names in help."""

    command_class = CtaCommand
    group_class = type  # Click uses the parent group's class for nested groups.

    def __init__(self, *args: Any, aliases: list[str] | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.params.extend(GLOBAL_OPTIONS)
        self.aliases = aliases or []
        self._aliases: dict[str, str] = {}

    @override
    def add_command(self, cmd: click.Command, name: str | None = None, aliases: list[str] | None = None) -> None:
        super().add_command(cmd, name=name)
        if not isinstance(cmd, click.Group):
            cmd.params.extend(option for option in GLOBAL_OPTIONS if option not in cmd.params)

        canonical = name or cmd.name
        if canonical is None:
            raise TypeError("Command has no name.")
        if aliases is None:
            aliases = getattr(cmd, "aliases", None)
        for alias in aliases or ():
            self._aliases[alias] = canonical

    def resolve_alias(self, cmd_name: str) -> str:
        return self._aliases.get(cmd_name, cmd_name)

    @override
    def get_command(self, ctx: click.Context, cmd_name: str) -> click.Command | None:
        return super().get_command(ctx, self.resolve_alias(cmd_name))

    @override
    def format_commands(self, ctx: click.Context, formatter: click.HelpFormatter) -> None:
        names = self.list_commands(ctx)
        limit = formatter.width - 6 - max(map(len, names), default=0)
        rows = []
        for name in names:
            cmd = self.get_command(ctx, name)
            if cmd is None or cmd.hidden:
                continue
            aliases = sorted(alias for alias, target in self._aliases.items() if target == name)
            label = f"{name} ({','.join(aliases)})" if aliases else name
            rows.append((label, cmd.get_short_help_str(limit)))

        if rows:
            with formatter.section("Commands"):
                formatter.write_dl(rows)
