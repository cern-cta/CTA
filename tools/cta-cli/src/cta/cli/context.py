# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Application context and version management for CTA Operations Cli.

This module defines the application context dataclass that holds shared state
between Cli commands, including configuration and CTA client instances.
It also manages version detection for the Cli package.
"""

import importlib.util
import logging
from collections.abc import Callable
from dataclasses import asdict, dataclass
from functools import cached_property
from importlib.metadata import PackageNotFoundError, version
from typing import Any, TypeVar

import click
from cta.cli.config import AppConfig
from cta.common.config import NOT_SET
from cta.sdk import get_cta_client
from cta.sdk.client.protocol import CtaClient
from cta.sdk.models.workflow import Requester

try:
    __version__ = version("cta-cli")
except PackageNotFoundError:
    __version__ = "UNKNOWN"

logger = logging.getLogger(__name__)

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


def _create_client(config: AppConfig) -> CtaClient:
    """Create the client of the selected backend.

    Raises:
        click.ClickException: If the configuration of the backend is missing or invalid.
    """
    backend = config.backend
    if backend == "GRPC" and config.backends.GRPC.endpoint is NOT_SET:
        raise click.ClickException(
            "The admin API is not configured: set its endpoint and authentication in [backends.GRPC] of cta-cli.toml. "
            'To keep using cta-admin for now, set `backend = "CTA_ADMIN"`, which is deprecated.'
        )
    if backend == "CTA_ADMIN":
        logger.warning("The CTA_ADMIN backend is deprecated and will be removed: configure [backends.GRPC] instead")
    try:
        return get_cta_client(backend, **asdict(getattr(config.backends, backend)))
    except ValueError as exc:
        raise click.ClickException(f"Invalid [backends.{backend}] configuration: {exc}") from exc


class AppContext:
    """Application context containing shared Cli state.

    This object is passed through Click's context object to all
    subcommands, making the configuration and CTA client available
    throughout the command execution.

    Attributes:
        config: Application configuration containing display, logging,
            and backend settings.
        workflow: Options of the `workflow` command group.
    """

    def __init__(
        self, config: AppConfig, cta_client: CtaClient | None = None, workflow: WorkflowOptions | None = None
    ) -> None:
        self.config = config
        self.workflow = workflow
        if cta_client is not None:
            self.cta_client = cta_client

    @cached_property
    def cta_client(self) -> CtaClient:
        """Client of the selected backend, created by the first command using it: many only need the local hardware."""
        return _create_client(self.config)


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
