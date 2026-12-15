# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import click
from cta.cli.click_extension.aliases import ClickAliasedGroup
from cta.cli.context import AppContext
from cta.cli.display.printers import print_dataclasses
from rich import print


@click.group(cls=ClickAliasedGroup, aliases=["vo"])
def virtual_organization():
    """Manage CTA Virtual organizations."""


@virtual_organization.command(aliases=["add"])
@click.argument("name")
@click.option("--disk-instance", "--di", required=True)
@click.option("--read-max-drives", "--rmd", required=True, type=click.INT)
@click.option("--write-max-drives", "--wmd", required=True, type=click.INT)
@click.option("--type", "-t", type=click.Choice(["DEFAULT", "REPACK"]), default="DEFAULT", show_default=True)
@click.option("--comment", "-c", required=True)
@click.pass_obj
def create(
    obj: AppContext, name: str, disk_instance: str, read_max_drives: int, write_max_drives: int, type: str, comment: str
):
    """Create a virtual organization to CTA."""
    obj.cta_client.virtual_organization.create(
        name,
        disk_instance_name=disk_instance,
        is_repack_vo=(type == "REPACK"),
        max_read_drives=read_max_drives,
        max_write_drives=write_max_drives,
        comment=comment,
    )
    print(f"VirtualOrganization({name}) CREATED")


@virtual_organization.command(aliases=["ch"])
@click.argument("name")
@click.option("--disk-instance", "--di")
@click.option("--read-max-drives", "--rmd", type=click.INT)
@click.option("--write-max-drives", "--wmd", type=click.INT)
@click.option("--max-file-size", "--mfs", type=click.INT)
@click.option("--type", "-t", type=click.Choice(["DEFAULT", "REPACK"]))
@click.option("--comment", "-c")
@click.pass_obj
def update(
    obj: AppContext,
    name: str,
    disk_instance: str | None,
    read_max_drives: int | None,
    write_max_drives: int | None,
    max_file_size: int | None,
    type: str | None,
    comment: str | None,
):
    """Update CTA virtual organization."""
    obj.cta_client.virtual_organization.update(
        name,
        disk_instance_name=disk_instance,
        is_repack_vo=(type == "REPACK") if type else None,
        max_read_drives=read_max_drives,
        max_write_drives=write_max_drives,
        max_file_size=max_file_size,
        comment=comment,
    )
    print(f"VirtualOrganization({name}) UPDATED")


@virtual_organization.command("list", aliases=["ls"])
@click.pass_obj
def list_command(obj: AppContext):
    """List CTA virtual organizations."""
    data = obj.cta_client.virtual_organization.list()
    print_dataclasses(data, display_config=obj.config.display)


@virtual_organization.command()
@click.argument("name")
@click.pass_obj
def get(obj: AppContext, name: str):
    """Get virtual organization registered in CTA."""
    print_dataclasses(obj.cta_client.virtual_organization.get(name), display_config=obj.config.display)


@virtual_organization.command(aliases=["rm"])
@click.argument("name")
@click.pass_obj
def delete(obj: AppContext, name: str):
    """Remove a virtual organization from CTA."""
    obj.cta_client.virtual_organization.delete(name)
    print(f"VirtualOrganization({name}) DELETED")
