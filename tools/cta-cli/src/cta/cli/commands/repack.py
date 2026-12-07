# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import click
from cta.cli.click_extension.aliases import ClickAliasedGroup
from cta.cli.click_extension.custom_types import enum_choice
from cta.cli.context import AppContext
from cta.cli.display.printers import print_dataclasses
from cta.sdk.models import RepackOperation
from rich import print


@click.group(cls=ClickAliasedGroup, aliases=["re"])
def repack():
    """Manage CTA Repacks."""


@repack.command(aliases=["add"])
@click.argument("name")
@click.option("--mount-policy", "--mp", required=True)
@click.option(
    "--operation",
    "--action",
    type=click.Choice([o.name for o in RepackOperation], case_sensitive=False),
    default=RepackOperation.BOTH.name,
    callback=enum_choice(RepackOperation),
    show_default=True,
)
@click.option("--buffer-url", "--burl")
@click.option("--max-files-to-select", "--mfts", type=click.INT)
@click.option("--no-recall", "--nr", is_flag=True)
@click.pass_obj
def create(
    obj: AppContext,
    name: str,
    mount_policy: str,
    operation: RepackOperation,
    buffer_url: str | None,
    max_files_to_select: int | None,
    no_recall: bool,
):
    """Create CTA tape repack."""
    obj.cta_client.repack_request.create(
        name,
        mount_policy_name=mount_policy,
        operation=operation,
        buffer_url=buffer_url,
        max_files_to_select=max_files_to_select,
        no_recall=no_recall,
    )
    print(f"RepackRequest({name}) CREATED")


@repack.command("list", aliases=["ls"])
@click.pass_obj
def list_command(obj: AppContext):
    """List CTA tape repacks in CTA."""
    print_dataclasses(obj.cta_client.repack_request.list(), display_config=obj.config.display)


@repack.command()
@click.argument("name")
@click.pass_obj
def get(obj: AppContext, name: str):
    """Get tape repack registered in CTA."""
    print_dataclasses(obj.cta_client.repack_request.get(name), display_config=obj.config.display)


@repack.command(aliases=["rm"])
@click.argument("name")
@click.pass_obj
def delete(obj: AppContext, name: str):
    """Remove a CTA tape repack."""
    obj.cta_client.repack_request.delete(name)
    print(f"RepackRequest({name}) DELETED")
