# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import file_options
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import RecycleBinTapeFileDao
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import ArchiveFile, Checksum, ChecksumAlgorithm, DiskFile, File, Owner, RecycleBinTapeFile, TapeFile


def _epoch(time: datetime | int | None) -> int | None:
    return int(time.timestamp()) if isinstance(time, datetime) else time


class RecycleBinTapeFileDaoCtaAdmin(RecycleBinTapeFileDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "recycletf"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> RecycleBinTapeFile:
        return RecycleBinTapeFile(
            file=File(
                archive_file=ArchiveFile(
                    archive_id=int(raw_data["archiveFileId"]),
                    storage_class_name=raw_data["storageClass"],
                    creation_time=datetime.fromtimestamp(int(raw_data["archiveFileCreationTime"]), tz=UTC),
                    size=int(raw_data["sizeInBytes"]),
                    checksums=[
                        Checksum(ChecksumAlgorithm(checksum["type"]), checksum["value"])
                        for checksum in raw_data["checksum"]
                    ],
                ),
                tape_file=TapeFile(
                    vid=str(raw_data["vid"]),
                    copy_number=int(raw_data["copyNb"]),
                    block_id=int(raw_data["blockId"]),
                    fseq=int(raw_data["fseq"]),
                ),
                disk_file=DiskFile(
                    id=raw_data["diskFileId"],
                    disk_instance_name=raw_data["diskInstance"],
                    path=raw_data["diskFilePath"],
                    owner=Owner(uid=int(raw_data["diskFileUid"]), gid=int(raw_data["diskFileGid"])),
                ),
            ),
            disk_file_id_when_deleted=raw_data["diskFileIdWhenDeleted"],
            deletion_time=datetime.fromtimestamp(int(raw_data["recycleLogTime"]), tz=UTC),
            deletion_reason=raw_data["reasonLog"],
            virtual_organization_name=raw_data["virtualOrganization"],
        )

    @override
    def get_all_copies(self, *args: int | str) -> tuple[RecycleBinTapeFile, ...]:
        resource_id = file_options(args)
        tape_files = tuple(
            self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.list(self.resource_type, resource_id)
        )
        if not tape_files:
            raise ResourceNotFoundError(self.resource_type, resource_id)
        return tape_files

    @override
    def get(self, *args: int | str, vid: str) -> RecycleBinTapeFile:
        resource_id = file_options(args) | {"vid": vid}

        return self.raw_data_to_resource(self._wrapper.get(self.resource_type, resource_id))

    @override
    def list(
        self,
        *,
        vid: str | None = None,
        archive_id: int | None = None,
        copy_number: int | None = None,
        disk_file_ids: Iterable[str] | None = None,
        disk_instance_name: str | None = None,
        virtual_organization_name: str | None = None,
        min_deletion_time: datetime | int | None = None,
        max_deletion_time: datetime | int | None = None,
    ) -> Iterator[RecycleBinTapeFile]:
        filters = {
            "vid": vid,
            "id": archive_id,
            "copynb": copy_number,
            "instance": disk_instance_name,
            "virtualorganisation": virtual_organization_name,
            "logunixtimemin": _epoch(min_deletion_time),
            "logunixtimemax": _epoch(max_deletion_time),
        }
        yield from (
            self.raw_data_to_resource(raw_item)
            for raw_item in self._wrapper.iter_per_disk_file_id(self.resource_type, filters, disk_file_ids)
        )

    @override
    def restore(self, file: File, /) -> str:
        raise NotImplementedError("cta-admin cannot restore the files of the recycle bin, use the GRPC backend")
