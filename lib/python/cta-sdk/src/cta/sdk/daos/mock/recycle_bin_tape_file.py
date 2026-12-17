# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterable, Iterator
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any, override

from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.daos.mock.tape_file import file_matcher
from cta.sdk.daos.protocols import RecycleBinTapeFileDao
from cta.sdk.exceptions import BackendError, ResourceNotFoundError, UserError
from cta.sdk.models import File, RecycleBinTapeFile


def _as_datetime(value: datetime | int) -> datetime:
    return value if isinstance(value, datetime) else datetime.fromtimestamp(value, tz=UTC)


class RecycleBinTapeFileDaoMock(RecycleBinTapeFileDao):
    """Mock implementation of the recycle bin tape file Dao.

    Note:
        `RecycleBinTapeFileDao` cannot add entries, they have to be seeded through `CtaMockHandler.create`.
    """

    resource_type = RecycleBinTapeFile

    def __init__(self, mock_handler: CtaMockHandler):
        self._handler = mock_handler

    @override
    def get_all_copies(self, *args: Any) -> tuple[RecycleBinTapeFile, ...]:
        matches, identity = file_matcher(args)
        copies = tuple(recycled for recycled in self._handler.iter(self.resource_type) if matches(recycled.file))
        if not copies:
            raise ResourceNotFoundError(self._handler.class_to_dir_name(self.resource_type), identity)
        return copies

    @override
    def get(self, *args: Any, vid: str) -> RecycleBinTapeFile:
        matches, identity = file_matcher(args)
        try:
            return next(
                recycled
                for recycled in self._handler.iter(self.resource_type)
                if matches(recycled.file) and recycled.file.tape_file.vid == vid
            )
        except StopIteration as e:
            raise ResourceNotFoundError(
                self._handler.class_to_dir_name(self.resource_type), {**identity, "vid": vid}
            ) from e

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
        ids = None if disk_file_ids is None else set(disk_file_ids)
        # The same check as the frontend: unlike `tapefile ls`, disk file IDs do not need a disk instance, and the copy
        # number does not count as a search option on its own
        options = (
            vid,
            archive_id,
            ids,
            disk_instance_name,
            virtual_organization_name,
            min_deletion_time,
            max_deletion_time,
        )
        if all(option is None for option in options):
            raise BackendError("Must specify at least one search option", 1, "recycletf ls")

        min_time = None if min_deletion_time is None else _as_datetime(min_deletion_time)
        max_time = None if max_deletion_time is None else _as_datetime(max_deletion_time)

        yield from (
            recycled
            for recycled in self._handler.iter(self.resource_type)
            if (vid is None or recycled.file.tape_file.vid == vid)
            and (archive_id is None or recycled.file.archive_file.archive_id == archive_id)
            and (copy_number is None or recycled.file.tape_file.copy_number == copy_number)
            and (ids is None or recycled.file.disk_file.id in ids)
            and (disk_instance_name is None or recycled.file.disk_file.disk_instance_name == disk_instance_name)
            and (virtual_organization_name is None or recycled.virtual_organization_name == virtual_organization_name)
            and (min_time is None or recycled.deletion_time >= min_time)
            and (max_time is None or recycled.deletion_time <= max_time)
        )

    @override
    def restore(self, file: File, /) -> str:
        def identity(f: File) -> tuple[str, str, int, int]:
            return (
                f.tape_file.vid,
                f.disk_file.disk_instance_name,
                f.archive_file.archive_id,
                f.tape_file.copy_number,
            )

        for recycled in self._handler.iter(self.resource_type):
            if identity(recycled.file) == identity(file):
                # only the disk file ID comes from the caller
                recycled_disk_file = replace(recycled.file.disk_file, id=file.disk_file.id)
                self._handler.create(replace(recycled.file, disk_file=recycled_disk_file))
                self._handler.delete(self.resource_type, *self._handler.primary_keys(recycled))
                return ""
        raise UserError("The file is not in the recycle bin", file)
