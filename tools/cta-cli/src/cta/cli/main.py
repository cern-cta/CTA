# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Main Cli entry point for CTA Operations.

This module defines the root Click command group and handles the initialization
of the Cli environment, including configuration loading, logging setup, and
CTA client initialization. It also manages dynamic loading of command modules.
"""

import importlib
import pkgutil
import sys

import click
from cta.cli.display.printers import print_dataclasses
from cta.sdk.client.grpc.exceptions import WorkflowConfigError, WorkflowRpcError
from cta.sdk.exceptions import CtaSdkError
from rich.console import Console
from rich.panel import Panel

from .click_extension.aliases import ClickAliasedGroup
from .click_extension.options import GlobalOptions
from .context import AppContext, __version__


@click.group("cta", context_settings={"help_option_names": ["-h", "--help"]}, cls=ClickAliasedGroup)
@click.version_option(__version__, prog_name="cta")
@click.pass_context
def cta(ctx: click.Context) -> None:
    """Manage CERN Tape Archive (CTA) operations from the command line.

    This is the main entry point for the CTA operations Cli. Use subcommands to
    manage tapes, drives, storage classes, and other CTA resources.
    """
    ctx.ensure_object(GlobalOptions)


@cta.command(aliases=["v"])
@click.pass_obj
def cta_version(obj: AppContext):
    """Show CTA backend version information."""
    print_dataclasses(obj.cta_client.cta_version, display_config=obj.config.display)


def load_commands(package_name: str):
    """Dynamically load all command modules from a package.

    Imports all modules from the specified package and registers any
    Click Group objects found as subcommands of the main cta group.

    Args:
        package_name: Fully qualified name of the package to load commands from.
    """
    package = importlib.import_module(package_name)

    for _, module_name, _ in pkgutil.iter_modules(package.__path__):
        module = importlib.import_module(f"{package_name}.{module_name}")
        for attr_name in dir(module):
            attr = getattr(module, attr_name)
            if isinstance(attr, click.Group):
                # Preserve aliases when adding command
                cta.add_command(attr)


class WorkflowRpcCliError(click.ClickException):
    """Workflow gRPC call failed at the transport level (exit code 2)."""

    # we set a custom exit code to highlight that this is a server error
    exit_code = 2


class WorkflowConfigCliError(click.ClickException):
    """Workflow gRPC call failed due to misconfiguration (exit code 3)."""

    # we set a custom exit code to highlight that this is a configuration error
    exit_code = 3


def run(argv: list[str] | None = None) -> None:
    """Run the Cli application and map exceptions to standard exit codes."""
    load_commands("cta.cli.commands")
    options = GlobalOptions()
    try:
        try:
            cta.main(args=argv, standalone_mode=False, obj=options)
        except WorkflowRpcError as exc:
            raise WorkflowRpcCliError(str(exc)) from exc
        except WorkflowConfigError as exc:
            raise WorkflowConfigCliError(str(exc)) from exc
        except CtaSdkError as exc:
            raise click.ClickException(str(exc)) from exc
    except click.ClickException as exc:
        if options.output in {"raw", "json"}:
            exc.show(file=sys.stderr)
        else:
            console = Console(file=sys.stderr)
            console.print(Panel(str(exc), title="[red]Error[/red]", title_align="left"))
        raise SystemExit(exc.exit_code) from exc


def main():
    """Entry point for the Cli application.

    Loads command modules and starts the Cli event loop.
    """
    run()


if __name__ == "__main__":
    main()
