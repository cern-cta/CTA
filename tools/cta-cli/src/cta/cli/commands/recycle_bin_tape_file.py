# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import click
from cta.cli.click_extension.aliases import ClickAliasedGroup
from cta.cli.context import AppContext
from cta.cli.display.printers import print_dataclasses


@click.group(cls=ClickAliasedGroup, aliases=["rbtf"])
def recycle_bin_tape_file():
    """Inspect CTA files in the recycle bin."""


@recycle_bin_tape_file.command("list", aliases=["ls"])
@click.option("--vid", "-v")
@click.option("--archive-id", type=click.INT)
@click.option("--copy-number", type=click.INT, help="Only with another filter.")
@click.option("--disk-file-id", "--dfid", "disk_file_ids", multiple=True, help="Repeat for several files.")
@click.option("--disk-instance", "--di")
@click.option("--min-deletion-time", "--lmint", type=click.INT)
@click.option("--max-deletion-time", "--lmaxt", type=click.INT)
@click.option("--virtual-organization", "--vo")
@click.pass_obj
def list_command(
    obj: AppContext,
    vid: str | None,
    archive_id: int | None,
    copy_number: int | None,
    disk_file_ids: tuple[str, ...],
    disk_instance: str | None,
    min_deletion_time: int | None,
    max_deletion_time: int | None,
    virtual_organization: str | None,
):
    """List CTA files in the recycle bin."""
    if not any(
        [
            vid,
            archive_id is not None,
            virtual_organization,
            disk_instance,
            disk_file_ids,
            min_deletion_time is not None,
            max_deletion_time is not None,
        ]
    ):
        raise click.UsageError(
            "You must specify one of: --vid, --archive-id, --disk-file-id, --disk-instance, --virtual-organization, "
            "--min-deletion-time, or --max-deletion-time"
        )

    kwargs = {}
    kwargs |= {"vid": vid} if vid else {}
    kwargs |= {"archive_id": archive_id} if archive_id is not None else {}
    kwargs |= {"copy_number": copy_number} if copy_number is not None else {}
    kwargs |= {"virtual_organization_name": virtual_organization} if virtual_organization else {}
    kwargs |= {"min_deletion_time": min_deletion_time} if min_deletion_time is not None else {}
    kwargs |= {"max_deletion_time": max_deletion_time} if max_deletion_time is not None else {}
    kwargs |= {"disk_file_ids": disk_file_ids} if disk_file_ids else {}
    kwargs |= {"disk_instance_name": disk_instance} if disk_instance else {}

    print_dataclasses(obj.cta_client.recycle_bin_tape_file.list(**kwargs), display_config=obj.config.display)


@recycle_bin_tape_file.command()
@click.option("--archive-id", type=click.INT)
@click.option("--disk-id", type=str)
@click.option("--disk-instance", type=str)
@click.option("--vid", "-v", required=True)
@click.pass_obj
def get(obj: AppContext, archive_id: int | None, vid: str, disk_id: str | None, disk_instance: str | None):
    """Get CTA file in the recycle bin."""
    if archive_id is not None and (disk_id or disk_instance):
        raise click.UsageError("--archive-id and --disk-id/--disk-instance are mutually exclusive")
    if archive_id:
        print_dataclasses(
            obj.cta_client.recycle_bin_tape_file.get(archive_id, vid=vid), display_config=obj.config.display
        )
    elif disk_id and disk_instance:
        print_dataclasses(
            obj.cta_client.recycle_bin_tape_file.get(disk_id, disk_instance, vid=vid), display_config=obj.config.display
        )
    else:
        raise click.UsageError("You must specify either --archive-id or both --disk-id and --disk-instance")


@recycle_bin_tape_file.command()
@click.option("--archive-id", type=click.INT)
@click.option("--disk-id", type=str)
@click.option("--disk-instance", type=str)
@click.pass_obj
def get_all_copies(obj: AppContext, archive_id: int | None, disk_id: str | None, disk_instance: str | None):
    """Get all copies of a CTA file in the recycle bin."""
    if archive_id is not None and (disk_id or disk_instance):
        raise click.UsageError("--archive-id and --disk-id/--disk-instance are mutually exclusive")
    if archive_id:
        copies = obj.cta_client.recycle_bin_tape_file.get_all_copies(archive_id)
    elif disk_id and disk_instance:
        copies = obj.cta_client.recycle_bin_tape_file.get_all_copies(disk_id, disk_instance)
    else:
        raise click.UsageError("You must specify either --archive-id or both --disk-id and --disk-instance")
    print_dataclasses(copies, display_config=obj.config.display)
