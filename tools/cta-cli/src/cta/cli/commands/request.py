# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Commands for querying and summarizing CTA requests.

This module provides commands to view queued archive and retrieve request information,
with optional grouping by tape pool, logical library, or virtual organization.
"""

from typing import Literal, get_args

import click
from cta.cli.click_extension.aliases import ClickAliasedGroup
from cta.cli.click_extension.custom_types import enum_choice
from cta.cli.context import AppContext
from cta.cli.display.printers import print_dataclasses
from cta.sdk.daos.protocols.user_request import GroupBy, OrderBy
from cta.sdk.models import RequestType

GroupByAlias = Literal["ll", "tp", "vo"]
GROUP_BY_CHOICES = get_args(GroupBy) + get_args(GroupByAlias)
GROUP_BY_ALIAS_MAP = dict(zip(get_args(GroupByAlias), get_args(GroupBy), strict=False))


def normalize_group_by(ctx: click.Context, param: click.Parameter, value: str) -> str:
    """Expand the short grouping names accepted by the CLI."""
    return GROUP_BY_ALIAS_MAP.get(value, value)


@click.group(cls=ClickAliasedGroup, aliases=["rq"])
def request():
    """Manage CTA requests."""


@request.command("list", aliases=["ls"])
@click.option(
    "--type",
    "-t",
    "request_type",
    type=click.Choice([f.name for f in RequestType], case_sensitive=False),
    callback=enum_choice(RequestType),
)
@click.pass_obj
def list_command(obj: AppContext, request_type: RequestType | None):
    """List CTA requests by type."""
    queues = obj.cta_client.user_request.list(request_type=request_type)
    print_dataclasses(queues, display_config=obj.config.display)


@request.command(aliases=["s"])
@click.option(
    "--type",
    "-t",
    "request_type",
    type=click.Choice([f.name for f in RequestType], case_sensitive=False),
    callback=enum_choice(RequestType),
    required=True,
)
@click.option(
    "--group-by",
    "-g",
    type=click.Choice(GROUP_BY_CHOICES),
    callback=normalize_group_by,
    default="tape_pool_name",
)
@click.option(
    "--order-by",
    "-o",
    type=click.Choice(get_args(OrderBy)),
    default="queued_byte_count",
)
@click.pass_obj
def summary(
    obj: AppContext,
    request_type: RequestType,
    group_by: GroupBy,
    order_by: OrderBy,
):
    """Show request summary grouped by tape pool, library, or virtual organization."""
    queues = list(obj.cta_client.user_request.list(request_type=request_type))
    summary = obj.cta_client.user_request.summary(
        queues,
        group_by=group_by,
        order_by=order_by,
    )
    print_dataclasses(reversed(summary), display_config=obj.config.display)
