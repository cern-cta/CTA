# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from itertools import chain
from typing import override

from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.daos.protocols import VirtualOrganizationDao
from cta.sdk.exceptions import BackendError, ResourceNotFoundError
from cta.sdk.models import DiskInstance, StorageClass, TapePool, VirtualOrganization


class VirtualOrganizationDaoMock(VirtualOrganizationDao):
    resource_type = VirtualOrganization

    def __init__(self, mock_handler: CtaMockHandler):
        self._handler = mock_handler

    @override
    def create(
        self,
        name: str,
        /,
        *,
        disk_instance_name: str,
        is_repack_vo: bool = False,
        max_read_drives: int = 1,
        max_write_drives: int = 1,
        max_file_size: int = 1_000_000_000_000,
        comment: str = "From python cta-sdk",
    ) -> None:
        try:
            self._handler.get(DiskInstance, disk_instance_name)
        except ResourceNotFoundError as e:
            raise BackendError("Linked resource does not exist", 2, {}) from e
        virtual_organization = VirtualOrganization(
            name,
            disk_instance_name=disk_instance_name,
            is_repack_vo=is_repack_vo,
            max_read_drives=max_read_drives,
            max_write_drives=max_write_drives,
            max_file_size=max_file_size,
            metadata=self._handler.generate_metadata(comment=comment),
        )
        self._handler.create(virtual_organization)

    @override
    def get(self, name: str, /) -> VirtualOrganization:
        return self._handler.get(self.resource_type, name)

    @override
    def delete(self, name: str, /) -> None:
        for obj in chain(
            self._handler.iter(StorageClass),
            self._handler.iter(TapePool),
        ):
            if obj.virtual_organization_name == name:
                raise BackendError(
                    f"You can not delete {self.resource_type}({name}), it is referenced by {obj} ",
                    2,
                    obj,
                )
        self._handler.delete(self.resource_type, name)

    @override
    def list(self) -> Iterator[VirtualOrganization]:
        yield from self._handler.iter(self.resource_type)

    @override
    def update(
        self,
        name: str,
        /,
        *,
        disk_instance_name: str | None = None,
        is_repack_vo: bool | None = None,
        max_read_drives: int | None = None,
        max_write_drives: int | None = None,
        max_file_size: int | None = None,
        comment: str | None = None,
    ) -> None:
        with self._handler.update(self.resource_type, name) as virtual_organization:
            if disk_instance_name is not None:
                try:
                    virtual_organization.disk_instance_name = self._handler.get(DiskInstance, disk_instance_name).name
                except ResourceNotFoundError as e:
                    raise BackendError("Linked resource does not exist", 2, {}) from e
            if is_repack_vo is not None:
                virtual_organization.is_repack_vo = is_repack_vo
            if max_read_drives is not None:
                virtual_organization.max_read_drives = max_read_drives
            if max_write_drives is not None:
                virtual_organization.max_write_drives = max_write_drives
            if max_file_size is not None:
                virtual_organization.max_file_size = max_file_size

            virtual_organization.metadata = self._handler.refresh_metadata(
                virtual_organization.metadata, comment=comment
            )
