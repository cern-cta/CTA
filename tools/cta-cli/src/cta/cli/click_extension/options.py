# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Collect global options across Click contexts before initializing the application."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any, get_args, override

import click
from cta.cli.config import AppConfig, OutputFormat
from cta.cli.context import AppContext
from cta.common.config import CtaConfigLoader

DEFAULT_CONFIG = CtaConfigLoader.find_default_config_file(project_name="cta", file_name="cta-cli.toml")


@dataclass(slots=True)
class GlobalOptions:
    """Per-invocation options shared by parent groups and the selected command."""

    output: OutputFormat | None = None
    log_level: str | None = None
    debug: bool = False
    config_file: Path | None = DEFAULT_CONFIG

    def load_config(self) -> AppConfig:
        log_level = "DEBUG" if self.debug else self.log_level

        config = (
            CtaConfigLoader(AppConfig)
            .load_from_toml(self.config_file, file_exist_error="ignore")
            .set("display", "format", value=self.output)
            .set("logging", "level", value=log_level)
            .get_safe_config()
        )

        # Keep the resolved format for error reporting after Click closes the command context.
        self.output = config.display.format
        return config


def _collect(ctx: click.Context, param: click.Parameter, value: Any) -> None:
    if ctx.resilient_parsing or param.name is None:
        return
    if ctx.get_parameter_source(param.name) == click.core.ParameterSource.COMMANDLINE:
        setattr(ctx.ensure_object(GlobalOptions), param.name, value)


GLOBAL_OPTIONS = (
    click.Option(
        ["--output", "-o"],
        type=click.Choice(get_args(OutputFormat)),
        help="Override output format from the config file.",
        expose_value=False,
        callback=_collect,
    ),
    click.Option(
        ["--log-level"],
        type=click.Choice(["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"], case_sensitive=False),
        help="Override the log level from the config file.",
        expose_value=False,
        callback=_collect,
    ),
    click.Option(
        ["--debug"],
        is_flag=True,
        help="Enable debug logging. Takes precedence over --log-level.",
        expose_value=False,
        callback=_collect,
    ),
    click.Option(
        ["--config-file", "-C"],
        type=click.Path(path_type=Path),
        default=DEFAULT_CONFIG,
        show_default=True,
        help="Path to a TOML configuration file.",
        expose_value=False,
        callback=_collect,
    ),
)


class CtaCommand(click.Command):
    """Initialize logging and clients once Click has parsed the entire command path."""

    def __init__(self, *args: Any, aliases: list[str] | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.aliases = aliases or []

    @override
    def invoke(self, ctx: click.Context) -> Any:
        if isinstance(ctx.obj, GlobalOptions):
            ctx.obj = AppContext.from_config(ctx.obj.load_config())
        return super().invoke(ctx)
