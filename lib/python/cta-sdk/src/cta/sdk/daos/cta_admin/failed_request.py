# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import builtins
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import blob_checksum
from cta.sdk.daos.cta_admin._wrapper import FLAG, CtaAdminWrapper
from cta.sdk.daos.protocols import FailedRequestDao
from cta.sdk.models import (
    ArchiveFile,
    FailedRequest,
    FailedRequestDiskFile,
    FailedRequestSummary,
    RequestType,
    TapeFile,
)

# cta-admin request types
_REQUEST_TYPES: dict[str, RequestType] = {
    "ARCHIVE_REQUEST": RequestType.ARCHIVE,
    "RETRIEVE_REQUEST": RequestType.RETRIEVE,
}


class FailedRequestDaoCtaAdmin(FailedRequestDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "failedrequest"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> FailedRequest:
        """Convert a cta-admin failed request record.

        Raises:
            KeyError: If the request type is neither archive nor retrieve.
        """
        af = raw_data["af"]
        return FailedRequest(
            id=raw_data["objectId"],
            request_type=_REQUEST_TYPES[raw_data["requestType"]],
            requester_name=raw_data["requester"]["username"],
            requester_group=raw_data["requester"]["groupname"],
            archive_file=ArchiveFile(
                archive_id=int(af["archiveId"]),
                storage_class_name=af["storageClass"],
                creation_time=datetime.fromtimestamp(int(af["creationTime"]), tz=UTC),
                size=int(af["size"]),
                # A failed request carries a checksum blob, absent from the JSON when it is empty.
                checksums=[blob_checksum(checksum) for checksum in af.get("csb", {}).get("cs", [])],
            ),
            disk_file=FailedRequestDiskFile(
                disk_instance_name=af["diskInstance"],
                id=af.get("diskId", ""),
                # The disk file is absent from the JSON when the scheduler records none.
                path=af.get("df", {}).get("path", ""),
            ),
            # Archive requests have no tape copy yet.
            tape_file=(
                TapeFile(
                    vid=tf["vid"],
                    # The copy number is a field of the request, not of its tape file.
                    copy_number=int(raw_data["copyNb"]),
                    block_id=int(tf.get("blockId", 0)),
                    fseq=int(tf.get("fSeq", 0)),
                )
                if (tf := raw_data.get("tf")) and tf.get("vid")
                else None
            ),
            tape_pool_name=raw_data["tapepool"],
            total_retries=int(raw_data["totalretries"]),
            logs=raw_data["failurelogs"],
        )

    @override
    def list(
        self,
        *,
        request_type: RequestType | None = None,
        tape_pool_name: str | None = None,
        vid: str | None = None,
        logs: bool = False,
    ) -> Iterator[FailedRequest]:
        filters = {}
        filters |= {} if request_type is None else {"just" + request_type.name.lower(): FLAG}
        filters |= {} if tape_pool_name is None else {"tapepool": tape_pool_name}
        filters |= {} if vid is None else {"vid": vid}
        filters |= {"log": FLAG} if logs else {}

        yield from (
            self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.iter(self.resource_type, filters=filters)
        )

    @override
    def delete(self, id: str, /) -> None:
        self._wrapper.delete(self.resource_type, {"objectid": id})

    @override
    def summary(self) -> builtins.list[FailedRequestSummary]:
        return [
            FailedRequestSummary(
                request_type=_REQUEST_TYPES[raw_item["requestType"]],
                total_file_count=int(raw_item["totalFiles"]),
                total_byte_count=int(raw_item["totalSize"]),
                scheduler_backend_name=raw_item["schedulerBackendName"],
            )
            for raw_item in self._wrapper.list(self.resource_type, {"summary": FLAG})
            if raw_item["requestType"] != "TOTAL"
        ]
