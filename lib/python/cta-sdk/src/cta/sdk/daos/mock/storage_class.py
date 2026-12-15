# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from itertools import chain
from typing import override

from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.daos.protocols import StorageClassDao
from cta.sdk.exceptions import ResourceNotFoundError, UserError
from cta.sdk.models import ArchiveRoute, File, RecycleBinTapeFile, StorageClass, VirtualOrganization


class StorageClassDaoMock(StorageClassDao):
    resource_type = StorageClass

    def __init__(self, mock_handler: CtaMockHandler):
        self._handler = mock_handler

    @override
    def create(
        self,
        name: str,
        /,
        *,
        virtual_organization_name: str,
        replica_count: int = 1,
        comment: str,
    ) -> None:
        try:
            self._handler.get(VirtualOrganization, virtual_organization_name)
        except ResourceNotFoundError as e:
            raise UserError("Linked resource does not exist", {}) from e
        storage_class = StorageClass(
            name,
            virtual_organization_name=virtual_organization_name,
            replica_count=replica_count,
            metadata=self._handler.generate_metadata(comment=comment),
        )
        self._handler.create(storage_class)

    @override
    def get(self, name: str, /) -> StorageClass:
        return self._handler.get(self.resource_type, name)

    @override
    def delete(self, name: str, /) -> None:
        for obj in chain(
            (file for file in self._handler.iter(File) if file.archive_file.storage_class_name == name),
            (
                recycled
                for recycled in self._handler.iter(RecycleBinTapeFile)
                if recycled.file.archive_file.storage_class_name == name
            ),
            (route for route in self._handler.iter(ArchiveRoute) if route.storage_class_name == name),
        ):
            raise UserError(f"You can not delete {self.resource_type}({name}), it is referenced by {obj} ", obj)
        self._handler.delete(self.resource_type, name)

    @override
    def list(self, *, vid: str | None = None) -> Iterator[StorageClass]:
        if vid is None:
            yield from self._handler.iter(self.resource_type)
            return
        names = {file.archive_file.storage_class_name for file in self._handler.iter(File) if file.tape_file.vid == vid}
        yield from (
            storage_class for storage_class in self._handler.iter(self.resource_type) if storage_class.name in names
        )

    @override
    def update(
        self,
        name: str,
        /,
        *,
        virtual_organization_name: str | None = None,
        replica_count: int | None = None,
        comment: str | None = None,
    ) -> None:
        with self._handler.update(self.resource_type, name) as storage_class:
            if virtual_organization_name is not None:
                try:
                    storage_class.virtual_organization_name = self._handler.get(
                        VirtualOrganization, virtual_organization_name
                    ).name
                except ResourceNotFoundError as e:
                    raise UserError("Linked resource does not exist", {}) from e
            if replica_count is not None:
                storage_class.replica_count = replica_count

            storage_class.metadata = self._handler.refresh_metadata(storage_class.metadata, comment=comment)
