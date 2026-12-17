# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Application context and version management for CTA Operations Cli.

This module defines the application context dataclass that holds shared state
between Cli commands, including configuration and CTA client instances.
It also manages version detection for the Cli package.
"""

import importlib.util
from collections.abc import Callable
from dataclasses import asdict, dataclass
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Any, Self, TypeVar

import click
from cta.cli.config import AppConfig
from cta.common.logging import configure_logging
from cta.sdk import get_cta_client
from cta.sdk.client.protocol import CtaClient

if TYPE_CHECKING:
    from cta.sdk.client.grpc.workflow import WorkflowRpcClient

try:
    __version__ = version("cta-cli")
except PackageNotFoundError:
    __version__ = "UNKNOWN"

EXTRA_TPSRV = importlib.util.find_spec("cta.tapeserver.sdk") is not None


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
    """

    config: AppConfig
    cta_client: CtaClient
    workflow_client: WorkflowRpcClient | None = None

    @classmethod
    def from_config(cls, config: AppConfig) -> Self:
        """Initialize logging and clients using the resolved configuration."""
        configure_logging(config.logging)

        cta_client = get_cta_client(config.backend, **asdict(getattr(config.backends, config.backend)))
        workflow_client = None

        if config.workflow.frontend_endpoint:
            try:
                from cta.sdk.client.grpc.workflow import WorkflowRpcClient
            except ModuleNotFoundError as exc:
                raise click.ClickException(
                    "Workflow support requires optional dependencies. Install with: pip install 'cta-cli[workflow]'"
                ) from exc
            workflow_client = WorkflowRpcClient(config.workflow)

        return cls(config, cta_client, workflow_client=workflow_client)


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
