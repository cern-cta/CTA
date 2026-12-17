# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import functools
import json
import typing as t
from dataclasses import dataclass, fields
from pathlib import Path

import click
from cta.cli.click_extension.aliases import ClickAliasedGroup
from cta.cli.config import WorkflowConfig
from cta.cli.context import AppContext, WorkflowOptions
from cta.common.models import load_data
from cta.common.typing import unwrap_optional_type
from cta.sdk.exceptions import WorkflowConfigError
from cta.sdk.models import Checksum, ChecksumAlgorithm, Owner
from cta.sdk.models.workflow import Archive, CancelRetrieve, Create, Delete, FileInfo, Requester, Retrieve
from cta.sdk.workflow import DiskBufferUrls, WorkflowClient, eos_test_urls
from rich import print as print_rich
from rich.panel import Panel
from rich.pretty import Pretty


def print_message(
    format: t.Literal["json", "raw", "table"],
    message: dict[str, t.Any],
    title: str,
):
    """Print a request or a response in the specified format."""
    if format == "json":
        print(json.dumps(message, indent=2))
    elif format == "raw":
        print(message)
    else:
        pretty_message = Pretty(message, expand_all=True, indent_guides=False, max_string=128)
        print_rich(Panel(pretty_message, title=title, title_align="left"))


@dataclass
class WorkflowFileInfo:
    """The file of an event, as given by the command options or by a file from EOS."""

    archive_id: str | None = None
    id: int | None = None
    path: str | None = None
    uid: str | None = None
    gid: str | None = None
    size: int | None = None
    checksum: str | None = None
    xattr: dict[str, str] | None = None

    @property
    def color_repr(self) -> str:
        if self.path:
            return f"[cyan]{self.path}[/cyan] ([magenta]{self.archive_id}[/magenta])"
        elif self.id:
            return f"[cyan]0x{self.id:08x}[/cyan] ([magenta]{self.archive_id}[/magenta])"
        elif self.archive_id:
            return f"file ([magenta]{self.archive_id}[/magenta])"
        else:
            return "file"

    @classmethod
    def from_file(cls, f: t.IO[str]) -> WorkflowFileInfo:
        data = json.load(f)
        fi = cls(archive_id=data["xattr"].get("sys.archive.file_id"))
        fi.checksum = data.pop("checksumvalue", None) if data.pop("checksumtype", None) == "adler" else None

        return load_data(fi, data)

    def to_model(self) -> FileInfo:
        """Return the file as described in the events."""
        has_owner = self.uid is not None or self.gid is not None
        return FileInfo(
            archive_id=int(self.archive_id) if self.archive_id else None,
            disk_file_id=str(self.id) if self.id else None,
            path=self.path,
            owner=Owner(int(self.uid or 0), int(self.gid or 0)) if has_owner else None,
            size=self.size,
            checksums=[Checksum(ChecksumAlgorithm.ADLER32, self.checksum)] if self.checksum else [],
            xattr=self.xattr or {},
        )


REQUIRED_FIELDS = {field.name for field in fields(WorkflowFileInfo) if unwrap_optional_type(field.type) is None}


def file_info_options(required: set[str] | frozenset[str] = frozenset()):
    def _file_info_options(f: t.Callable[..., t.Any]):
        """Add --file-info and the individual file options.

        Pass a single `file_info: WorkflowFileInfo` argument to the wrapped command.
        """
        options = [
            click.option(
                "--file-info", "file_info_path", type=click.File("r"), help="Path to a file describing the target."
            )
        ]

        # iterate over all members of WorkflowFileInfo and add the corresponding option
        type_hints = t.get_type_hints(WorkflowFileInfo)

        for field in fields(WorkflowFileInfo):
            annotation = type_hints[field.name]
            inner_t = unwrap_optional_type(annotation)
            field_t = inner_t if inner_t is not None else annotation

            options.append(click.option(f"--{field.name.replace('_', '-')}", f"opt_{field.name}", type=field_t))

        @functools.wraps(f)
        def wrapper(*args: t.Any, **kwargs: t.Any):
            file_info_path = kwargs.pop("file_info_path")

            individual = {field.name: kwargs.pop(f"opt_{field.name}") for field in fields(WorkflowFileInfo)}
            required_fields = REQUIRED_FIELDS | required

            has_some_individual = any(v is not None for v in individual.values())
            has_all_required = all(v is not None for k, v in individual.items() if k in required_fields)

            if file_info_path and has_some_individual:
                raise click.UsageError("--file-info cannot be combined with --id/--path/--uid/--gid/--archive-id")
            if file_info_path:
                file_info = WorkflowFileInfo.from_file(file_info_path)
            elif has_all_required:
                file_info = WorkflowFileInfo(**individual)
            else:
                required_fields = ", ".join(f"--{f.replace('_', '-')}" for f in required_fields)
                raise click.UsageError(f"Provide either --file-info or all of {required_fields}")

            kwargs["file_info"] = file_info
            return f(*args, **kwargs)

        for opt in reversed(options):
            wrapper = opt(wrapper)
        return wrapper

    return _file_info_options


@click.group(cls=ClickAliasedGroup, aliases=["wf"])
@click.option("--user", "-u", required=True, help="User name to identify the request.")
@click.option("--group", "-g", required=True, help="Group name to identify the request.")
@click.option(
    "--disk-buffer-mode",
    type=click.Choice(["eos-test"]),
    help="Choose this to use a predefined disk buffer mode for workflow operations.",
)
@click.option(
    "--jwt-file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="JWT token for authentication with the workflow service.",
)
@click.option("--frontend-endpoint", help="gRPC server endpoint for CTA WFE services.")
@click.option("--disk-endpoint", help="Disk buffer endpoint for workflow operations.")
@click.option("--disk-instance", help="Disk instance identifier.")
@click.option("--timeout", type=int, help="Timeout in seconds for workflow gRPC calls.")
@click.option("--verify-cert/--no-verify-cert", default=None, help="Whether to verify the server's TLS certificate.")
@click.option(
    "--ca-cert-file",
    type=click.Path(exists=True, dir_okay=False, path_type=Path),
    help="Path to a custom CA/server cert PEM file for TLS trust.",
)
@click.option("--server-name-override", help="Optional TLS server name override for hostname mismatch testing.")
@click.option("--show-request", is_flag=True, help="Show outgoing workflow request (for debugging).")
@click.pass_obj
def workflow(
    obj: AppContext,
    user: str,
    group: str,
    disk_buffer_mode: t.Literal["eos-test"] | None,
    jwt_file: Path | None,
    frontend_endpoint: str | None,
    disk_endpoint: str | None,
    disk_instance: str | None,
    timeout: int | None,
    verify_cert: bool | None,
    ca_cert_file: Path | None,
    server_name_override: str | None,
    show_request: bool,
):
    """Manage CTA workflow RPC operations."""
    cfg = obj.config.workflow
    for attr, value in {
        "disk_buffer_mode": disk_buffer_mode,
        "jwt_token_file": jwt_file,
        "frontend_endpoint": frontend_endpoint,
        "disk_endpoint": disk_endpoint,
        "disk_instance": disk_instance,
        "timeout": timeout,
        "verify_cert": verify_cert,
        "ca_cert_file": ca_cert_file,
        "server_name_override": server_name_override,
    }.items():
        if value is not None:
            setattr(cfg, attr, value)

    if not cfg.frontend_endpoint:
        raise click.ClickException("CTA Workflow integration is not configured. Check [workflow] in cta-cli.toml.")

    obj.workflow = WorkflowOptions(Requester(user, group), show_request=show_request)


def _client(cfg: WorkflowConfig) -> WorkflowClient:
    assert cfg.frontend_endpoint
    if not cfg.verify_cert and not cfg.ca_cert_file:
        raise WorkflowConfigError(
            "workflow.verify_cert=false requires workflow.ca_cert_file for TLS trust: "
            "the certificate verification cannot be fully disabled."
        )
    endpoint = cfg.frontend_endpoint
    try:
        return WorkflowClient(
            endpoint if "://" in endpoint else f"https://{endpoint}",
            disk_instance=cfg.disk_instance,
            jwt_token_file=str(cfg.jwt_token_file) if cfg.jwt_token_file else None,
            ca_cert_file=None if cfg.verify_cert else str(cfg.ca_cert_file),
            server_name_override=cfg.server_name_override,
            timeout=cfg.timeout,
        )
    except ValueError as exc:
        raise WorkflowConfigError(str(exc)) from exc


def _disk_buffer_urls(cfg: WorkflowConfig, file: FileInfo) -> DiskBufferUrls | None:
    """Return the URLs of the predefined disk buffer, if one is configured."""
    if cfg.disk_buffer_mode is None:
        return None
    if cfg.disk_buffer_mode == "eos-test":
        return eos_test_urls(cfg.disk_endpoint, file)
    raise WorkflowConfigError(f"Unknown disk buffer mode '{cfg.disk_buffer_mode}'")


def _send(obj: AppContext, event: Create | Archive | Retrieve | CancelRetrieve | Delete, description: str):
    """Send an event, and display its response."""
    assert obj.workflow

    client = _client(obj.config.workflow)
    output_format = obj.config.display.format
    if obj.workflow.show_request:
        # before sending it, to display it whatever the outcome
        print_message(output_format, client.request(event), "Request")
    print_message(output_format, client.send(event), "[green]RSP_SUCCESS[/green]")
    if output_format not in ("raw", "json"):
        print_rich(f"WFE event {description}")


@workflow.command(aliases=["crt"])
@click.option("--storage-class", required=True, help="Storage class identifier.")
@file_info_options(required={"uid"})
@click.pass_obj
def create(
    obj: AppContext,
    file_info: WorkflowFileInfo,
    storage_class: str,
):
    if not storage_class:
        raise click.UsageError("Storage class must be provided with --storage-class")

    assert obj.workflow
    event = Create(file_info.to_model(), storage_class, obj.workflow.requester)
    _send(obj, event, f"CREATE submitted for {file_info.color_repr}")


@workflow.command(aliases=["arch"])
@click.option("--storage-class", required=True, help="Storage class identifier.")
@click.option("--service-url", help="Optional service URL for the archive operation.")
@file_info_options(required={"archive_id", "id", "path", "size"})
@click.pass_obj
def archive(
    obj: AppContext,
    file_info: WorkflowFileInfo,
    storage_class: str,
    service_url: str | None,
):
    if not storage_class:
        raise click.UsageError("Storage class must be provided with --storage-class")

    assert obj.workflow
    file = file_info.to_model()
    urls = _disk_buffer_urls(obj.config.workflow, file)
    event = Archive(
        file,
        storage_class,
        obj.workflow.requester,
        service_url=service_url or (urls and urls.service_url),
        report_url=urls and urls.archive_report_url,
        error_report_url=urls and urls.archive_error_report_url,
    )
    _send(obj, event, f"[blue]ARCHIVE[/blue] submitted for file {file_info.color_repr}")


@workflow.command(aliases=["prep"])
@click.option("--verify-only", is_flag=True, help="Prepare only a verify (do not actually stage)")
@click.option("--vid", help="Stage from a particular volume (provide ID)")
@click.option("--service-url", help="Optional service URL for the prepare operation.")
@file_info_options(required={"archive_id", "id", "path"})
@click.pass_obj
def prepare(obj: AppContext, file_info: WorkflowFileInfo, service_url: str | None, verify_only: bool, vid: str | None):
    assert obj.workflow
    file = file_info.to_model()
    urls = _disk_buffer_urls(obj.config.workflow, file)
    if urls is None:
        raise WorkflowConfigError(
            "Destination URL for prepare event is not provided and cannot be determined from disk buffer mode."
        )
    event = Retrieve(
        file,
        obj.workflow.requester,
        urls.retrieve_dst_url,
        vid=vid or None,
        verify_only=verify_only,
        service_url=service_url or urls.service_url,
        error_report_url=urls.retrieve_error_report_url,
    )
    _send(obj, event, f"[green]PREPARE[/green] submitted for file {file_info.color_repr}")


@workflow.command(aliases=["abort"])
@click.option("--object-store-id", required=True, help="Object store ID to abort.")
@file_info_options(required={"archive_id"})
@click.pass_obj
def abort_prepare(obj: AppContext, file_info: WorkflowFileInfo, object_store_id: str):
    assert obj.workflow
    event = CancelRetrieve(file_info.to_model(), obj.workflow.requester, object_store_id)
    _send(obj, event, f"[yellow]ABORT_PREPARE[/yellow] submitted for file {file_info.color_repr}")


@workflow.command(aliases=["del"])
@file_info_options(required={"archive_id", "id", "path"})
@click.pass_obj
def delete(
    obj: AppContext,
    file_info: WorkflowFileInfo,
):
    assert obj.workflow
    event = Delete(file_info.to_model(), obj.workflow.requester)
    _send(obj, event, f"[red]DELETE[/red] submitted for file {file_info.color_repr}")
