# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Sending workflow events to CTA, as the disk systems do.

A [WorkflowClient][cta.sdk.workflow.WorkflowClient] sends the events of one disk instance, which are the
models of [cta.sdk.models.workflow][]:

    client = WorkflowClient("https://cta-workflow-api.example.org:10956", disk_instance="eosctaatlas")
    event = Delete(FileInfo(archive_id=4242, disk_file_id="42"), Requester("atlas001", "zp"))
    response = client.send(event)

An event the API would reject before processing it raises a
[WorkflowConfigError][cta.sdk.exceptions.WorkflowConfigError] without being sent. Any other failure raises a
[WorkflowRpcError][cta.sdk.exceptions.WorkflowRpcError].
"""

from dataclasses import dataclass

from cta.sdk._native import WorkflowClient
from cta.sdk.models.workflow import FileInfo

__all__ = ["DiskBufferUrls", "WorkflowClient", "eos_test_urls"]


@dataclass(frozen=True)
class DiskBufferUrls:
    """The URLs a disk buffer gives in its events.

    Attributes:
        service_url: The file to archive.
        archive_report_url: Where to report an archival.
        archive_error_report_url: Where to report a failed archival.
        retrieve_dst_url: Where to write a retrieved file.
        retrieve_error_report_url: Where to report a failed retrieval.
    """

    service_url: str
    archive_report_url: str
    archive_error_report_url: str
    retrieve_dst_url: str
    retrieve_error_report_url: str


def _url(endpoint: str, query: dict[str, object], schema: str = "eosQuery") -> str:
    return f"{schema}://{endpoint}?" + "&".join(f"{key}={value}" for key, value in query.items())


def eos_test_urls(disk_endpoint: str, file: FileInfo) -> DiskBufferUrls:
    """Return the URLs of a file on an EOS disk buffer, for testing and troubleshooting.

    Args:
        disk_endpoint: The host of the EOS instance, with its port if needed.
        file: The file, with its archive file ID, its EOS file ID and its path.
    """
    fxid = None if file.disk_file_id is None else f"{int(file.disk_file_id):08x}"

    def report(event: str) -> dict[str, object]:
        return {
            "mgm.pcmd": "event",
            "mgm.fid": fxid,
            "mgm.logid": "cta",
            "mgm.event": event,
            "mgm.workflow": "default",
            "mgm.path": "/dummy_path",
            "mgm.ruid": "0",
            "mgm.rgid": "0",
        }

    path = f"{disk_endpoint}/{file.path}"
    error_endpoint = f"{disk_endpoint}//eos/wfe/passwd"
    archive_id = {"cta_archive_file_id": file.archive_id}
    # the error message is appended to the URL
    error_message = {"mgm.errmsg": ""}
    return DiskBufferUrls(
        service_url=_url(path, {"eos.lfn": f"fxid:{fxid}"}, schema="root"),
        archive_report_url=_url(disk_endpoint, report("sync::archived") | archive_id),
        archive_error_report_url=_url(error_endpoint, report("sync::archive_failed") | archive_id | error_message),
        retrieve_dst_url=_url(
            path,
            {
                "eos.lfn": f"fxid:{fxid}",
                "eos.ruid": "0",
                "eos.rgid": "0",
                "eos.injection": "1",
                "eos.workflow": "retrieve_written",
                "eos.space": "default",
            },
            schema="root",
        ),
        retrieve_error_report_url=_url(error_endpoint, report("sync::retrieve_failed") | error_message),
    )
