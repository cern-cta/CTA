# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import click
from cta.cli.click_extension.aliases import ClickAliasedGroup
from cta.cli.click_extension.custom_types import enum_choice
from cta.cli.context import AppContext
from cta.cli.display.printers import print_dataclasses
from cta.sdk.models import RequestType


@click.group(cls=ClickAliasedGroup, aliases=["fr"])
def failed_request():
    """Manage CTA failed requests."""


@failed_request.command("list", aliases=["ls"])
@click.option(
    "--type",
    "request_type",
    type=click.Choice([f.name for f in RequestType], case_sensitive=False),
    callback=enum_choice(RequestType),
)
@click.option("--tape-pool", "--tp")
@click.option("--vid", "-v")
@click.option("--logs", "-l", is_flag=True)
@click.pass_obj
def list_command(obj: AppContext, request_type: RequestType | None, tape_pool: str | None, vid: str | None, logs: bool):
    """List CTA failed requests."""
    print_dataclasses(
        obj.cta_client.failed_request.list(request_type=request_type, tape_pool_name=tape_pool, vid=vid, logs=logs),
        display_config=obj.config.display,
    )


@failed_request.command(aliases=["s"])
@click.pass_obj
def summary(obj: AppContext):
    """List CTA failed requests."""
    print_dataclasses(
        obj.cta_client.failed_request.summary(),
        display_config=obj.config.display,
    )


@failed_request.command(aliases=["rm"])
@click.argument("object_id")
@click.pass_obj
def delete(obj: AppContext, object_id: str):
    """Remove a CTA failed request."""
    obj.cta_client.failed_request.delete(object_id)
