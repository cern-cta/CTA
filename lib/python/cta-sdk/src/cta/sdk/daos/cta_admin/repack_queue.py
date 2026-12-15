# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import entry_log
from cta.sdk.daos.cta_admin._wrapper import FLAG, CtaAdminWrapper
from cta.sdk.daos.protocols import RepackQueueDao
from cta.sdk.models import (
    RepackDestination,
    RepackOperation,
    RepackQueue,
    RepackStartInfo,
    RepackState,
    RepackStatistics,
)

_OPERATION_FLAGS: dict[RepackOperation, dict[str, Any]] = {
    RepackOperation.MOVE: {"justmove": FLAG},
    RepackOperation.ADDCOPIES: {"justaddcopies": FLAG},
    RepackOperation.BOTH: {},
}


class RepackQueueDaoCtaAdmin(RepackQueueDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "repack"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> RepackQueue:
        return RepackQueue(
            raw_data["vid"],
            tape_pool_name=raw_data["tapepool"],
            state=RepackState["TO_EXPAND" if raw_data["status"] == "ToExpand" else raw_data["status"].upper()],
            failed_file_count=int(raw_data["totalFailedFiles"]),
            disk_buffer_url=raw_data["repackBufferUrl"],
            duration=timedelta(seconds=int(raw_data["repackTime"])),
            finished_time=(
                datetime.fromtimestamp(int(time), tz=UTC)
                if ((time := raw_data.get("repackFinishedTime")) and time != "0")
                else None
            ),
            destination_infos=[
                RepackDestination(vid=info["vid"], file_count=int(info["files"]), byte_count=int(info["bytes"]))
                for info in raw_data["destinationInfos"]
            ],
            last_expanded_fseq=int(raw_data["lastExpandedFseq"]),
            start_info=RepackStartInfo(
                file_count=int(raw_data["totalFilesOnTapeAtStart"]),
                byte_count=int(raw_data["totalBytesOnTapeAtStart"]),
                creation=entry_log(raw_data["creationLog"]),
                is_all_files_selected_at_start=raw_data["allFilesSelectedAtStart"],
            ),
            archive_statistics=RepackStatistics(
                total_file_count=int(raw_data["totalFilesToArchive"]),
                total_byte_count=int(raw_data["totalBytesToArchive"]),
                transferred_file_count=int(raw_data["archivedFiles"]),
                transferred_byte_count=int(raw_data["archivedBytes"]),
                failed_file_count=int(raw_data["failedToArchiveFiles"]),
                failed_byte_count=int(raw_data["failedToArchiveBytes"]),
            ),
            retrieve_statistics=RepackStatistics(
                total_file_count=int(raw_data["totalFilesToRetrieve"]),
                total_byte_count=int(raw_data["totalBytesToRetrieve"]),
                transferred_file_count=int(raw_data["retrievedFiles"]),
                transferred_byte_count=int(raw_data["retrievedBytes"]),
                failed_file_count=int(raw_data["failedToRetrieveFiles"]),
                failed_byte_count=int(raw_data["failedToRetrieveBytes"]),
            ),
        )

    @override
    def get(self, vid: str, /) -> RepackQueue:
        return self.raw_data_to_resource(self._wrapper.get(self.resource_type, {"vid": vid}))

    @override
    def list(self) -> Iterator[RepackQueue]:
        yield from (self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.list(self.resource_type))

    @override
    def delete(self, vid: str, /) -> None:
        self._wrapper.delete(self.resource_type, {"vid": vid})

    @override
    def create(
        self,
        vid: str,
        /,
        *,
        mount_policy_name: str,
        no_recall: bool = False,
        buffer_url: str | None = None,
        max_files_to_select: int | None = None,
        operation: RepackOperation = RepackOperation.BOTH,
    ) -> None:
        data = {"mountpolicy": mount_policy_name}
        data |= {} if buffer_url is None else {"bufferurl": buffer_url}
        data |= {} if max_files_to_select is None else {"maxfilestoselect": max_files_to_select}
        data |= {"no-recall": FLAG} if no_recall else {}
        data |= _OPERATION_FLAGS[operation]

        self._wrapper.create(self.resource_type, {"vid": vid}, data=data)
