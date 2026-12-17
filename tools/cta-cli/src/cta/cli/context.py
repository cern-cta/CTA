# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Application context and version management for CTA Operations Cli.

This module defines the application context dataclass that holds shared state
between Cli commands, including configuration and CTA client instances.
It also manages version detection for the Cli package.
"""

import importlib.util
from collections.abc import Callable
from dataclasses import dataclass
from importlib.metadata import PackageNotFoundError, version
from typing import Any, TypeVar

import click
from cta.cli.config import AppConfig
from cta.sdk.client.protocol import CtaClient
from cta.sdk.models.workflow import Requester

try:
    __version__ = version("cta-cli")
except PackageNotFoundError:
    __version__ = "UNKNOWN"

EXTRA_TPSRV = importlib.util.find_spec("cta.tapeserver.sdk") is not None


@dataclass
class WorkflowOptions:
    """Options shared by the `workflow` commands, besides the ones overriding the configuration.

    Attributes:
        requester: The user on whose behalf the events are sent.
        show_request: Whether to display the requests.
    """

    requester: Requester
    show_request: bool = False


@dataclass
class AppContext:
    """Application context containing shared Cli state.

    This dataclass is passed through Click's context object to all
    subcommands, making the configuration and CTA client available
    throughout the command execution.

    Attributes:
        config: Application configuration containing display, logging,
            and backend settings.
        cta_client: Initialized CTA backend client for executing operations.
        workflow: Options of the `workflow` command group.
    """

    config: AppConfig
    cta_client: CtaClient
    workflow: WorkflowOptions | None = None


F = TypeVar("F", bound=Callable[..., Any])


def tapeserver_option(*option_args: str, **option_kwargs: Any) -> Callable[[F], F]:
    """Conditionally add Click options based on tapeserver availability.

    This decorator allows Cli commands to optionally support tapeserver-specific options
    only when the cta.tapeserver.sdk package is installed. If the package is not available,
    the decorator returns the function unchanged.

    Args:
        *option_args: Positional arguments to pass to click.option().
        **option_kwargs: Keyword arguments to pass to click.option().

    Returns:
        A decorator function that conditionally applies click.option decorator.
    """

    def decorator(func: F) -> F:
        # Detect project name automatically from package metadata of func module
        if EXTRA_TPSRV:
            return click.option(*option_args, **option_kwargs)(func)
        else:
            return func

    return decorator
