# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Collect global options across Click contexts before initializing the application."""

from collections.abc import Callable
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, get_args, override

import click
from cta.cli.config import AppConfig, OutputFormat
from cta.cli.context import AppContext
from cta.common.config import CtaConfigLoader
from cta.common.logging import configure_logging
from cta.sdk import get_cta_client

DEFAULT_CONFIG = CtaConfigLoader.find_default_config_file(project_name="cta", file_name="cta-cli.toml")


@dataclass
class GlobalOptions:
    """Per-invocation options shared by parent groups and the selected command."""

    output: OutputFormat | None = None
    log_level: str | None = None
    debug: bool = False
    config_file: Path | None = DEFAULT_CONFIG
    configure_workflow: Callable[[AppContext], None] | None = None

    def initialize(self) -> AppContext:
        log_level = "DEBUG" if self.debug else self.log_level

        config = (
            CtaConfigLoader(AppConfig)
            .load_from_toml(self.config_file, file_exist_error="ignore")
            .set("display", "format", value=self.output)
            .set("logging", "level", value=log_level)
            .get_safe_config()
        )

        self.output = config.display.format
        configure_logging(config.logging)

        cta_client = get_cta_client(config.backend, **asdict(getattr(config.backends, config.backend)))
        workflow_client = None

        # if a workflow endpoint has been configured, attempt to initialize the ProtobufRpcClient
        if config.workflow.frontend_endpoint:
            try:
                from cta.sdk.client.grpc.workflow import WorkflowRpcClient
            except ModuleNotFoundError as exc:
                raise click.ClickException(
                    "Workflow support requires optional dependencies. Install with: pip install 'cta-cli[workflow]'"
                ) from exc
            workflow_client = WorkflowRpcClient(config.workflow)

        app = AppContext(config, cta_client, workflow_client=workflow_client)
        if self.configure_workflow:
            self.configure_workflow(app)
        return app


def _collect(ctx: click.Context, param: click.Parameter, value: Any) -> None:
    if ctx.resilient_parsing or ctx.get_parameter_source(param.name or "") != click.core.ParameterSource.COMMANDLINE:
        return
    options = ctx.ensure_object(GlobalOptions)
    if param.name == "log_level":
        options.log_level = value
    elif param.name == "debug":
        options.debug = value
    elif param.name == "output":
        options.output = value
    elif param.name == "config_file":
        options.config_file = value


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

    @override
    def invoke(self, ctx: click.Context) -> Any:
        if isinstance(ctx.obj, GlobalOptions):
            ctx.obj = ctx.obj.initialize()
        return super().invoke(ctx)
