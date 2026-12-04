# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any, override

from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import TapeFileDao
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import Checksum, ChecksumAlgorithm, DiskFile, TapeFile


class TapeFileDaoCtaAdmin(TapeFileDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "tapefile"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> TapeFile:
        return TapeFile(
            int(raw_data["af"]["archiveId"]),
            storage_class_name=raw_data["af"]["storageClass"],
            creation_time=datetime.fromtimestamp(int(raw_data["af"]["creationTime"]), tz=UTC),
            size=int(raw_data["af"]["size"]),
            checksums=[
                Checksum(ChecksumAlgorithm(checksum["type"]), checksum["value"])
                for checksum in raw_data["af"]["checksum"]
            ],
            disk_file=DiskFile(
                id=raw_data["df"]["diskId"],
                disk_instance_name=raw_data["df"]["diskInstance"],
                uid=raw_data["df"]["ownerId"]["uid"],
                gid=raw_data["df"]["ownerId"]["gid"],
                path=raw_data["df"]["path"],
            ),
            vid=str(raw_data["tf"]["vid"]),
            block_id=int(raw_data["tf"]["blockId"]),
            fseq=int(raw_data["tf"]["fSeq"]),
        )

    @override
    def get_all_copies(self, *args: int | str) -> tuple[TapeFile, ...]:
        resource_id = {"id": args[0]} if len(args) == 1 else {"diskfileid": args[0], "instance": args[1]}
        tape_files = tuple(
            self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.list(self.resource_type, resource_id)
        )
        if not tape_files:
            raise ResourceNotFoundError(self.resource_type, resource_id)
        return tape_files

    @override
    def get(self, *args: int | str, vid: str) -> TapeFile:
        resource_id = (
            {"id": args[0], "vid": vid} if len(args) == 1 else {"diskfileid": args[0], "instance": args[1], "vid": vid}
        )

        return self.raw_data_to_resource(self._wrapper.get(self.resource_type, resource_id))

    @override
    def list(self, **kwargs: object) -> Iterator[TapeFile]:
        filters = {}
        filters |= {"vid": kwargs["vid"]} if "vid" in kwargs else {}
        filters |= (
            {"fxidfile": kwargs["disk_file_ids_file"], "instance": kwargs["disk_instance_name"]}
            if "disk_file_ids_file" in kwargs
            else {}
        )

        yield from (
            self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.iter(self.resource_type, filters=filters)
        )

    @override
    def delete(self, *args: int | str, vid: str, reason: str) -> None:
        resource_id = {"id": args[0]} if len(args) == 1 else {"diskfileid": args[0], "instance": args[1]}
        resource_id |= {"vid": vid, "reason": reason}
        self._wrapper.delete("tapefile", resource_id)
