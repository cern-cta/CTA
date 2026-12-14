# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import file_options
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import TapeFileDao
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import ArchiveFile, Checksum, ChecksumAlgorithm, DiskFile, File, Owner, TapeFile


class TapeFileDaoCtaAdmin(TapeFileDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "tapefile"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> File:
        af, tf, df = raw_data["af"], raw_data["tf"], raw_data["df"]
        return File(
            archive_file=ArchiveFile(
                archive_id=int(af["archiveId"]),
                storage_class_name=af["storageClass"],
                creation_time=datetime.fromtimestamp(int(af["creationTime"]), tz=UTC),
                size=int(af["size"]),
                checksums=[
                    Checksum(ChecksumAlgorithm(checksum["type"]), checksum["value"]) for checksum in af["checksum"]
                ],
            ),
            tape_file=TapeFile(
                vid=str(tf["vid"]),
                copy_number=int(tf["copyNb"]),
                block_id=int(tf["blockId"]),
                fseq=int(tf["fSeq"]),
            ),
            disk_file=DiskFile(
                id=df["diskId"],
                disk_instance_name=df["diskInstance"],
                path=df["path"],
                owner=Owner(uid=int(df["ownerId"]["uid"]), gid=int(df["ownerId"]["gid"])),
            ),
        )

    @override
    def get_all_copies(self, *args: int | str) -> tuple[File, ...]:
        resource_id = file_options(args)
        tape_files = tuple(
            self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.list(self.resource_type, resource_id)
        )
        if not tape_files:
            raise ResourceNotFoundError(self.resource_type, resource_id)
        return tape_files

    @override
    def get(self, *args: int | str, vid: str) -> File:
        resource_id = file_options(args) | {"vid": vid}

        return self.raw_data_to_resource(self._wrapper.get(self.resource_type, resource_id))

    @override
    def list(
        self,
        *,
        vid: str | None = None,
        disk_file_ids: Iterable[str] | None = None,
        disk_instance_name: str | None = None,
    ) -> Iterator[File]:
        filters = {"vid": vid, "instance": disk_instance_name}
        yield from (
            self.raw_data_to_resource(raw_item)
            for raw_item in self._wrapper.iter_per_disk_file_id(self.resource_type, filters, disk_file_ids)
        )

    @override
    def delete(self, *args: int | str, vid: str, reason: str) -> None:
        resource_id = file_options(args) | {"vid": vid, "reason": reason}
        self._wrapper.delete("tapefile", resource_id)
