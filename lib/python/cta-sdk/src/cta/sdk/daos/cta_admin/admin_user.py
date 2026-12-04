# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import entry_log
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import AdminUserDao
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import AdminUser, Metadata


class AdminUserDaoCtaAdmin(AdminUserDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "admin"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> AdminUser:
        return AdminUser(
            raw_data["user"],
            metadata=Metadata(
                entry_log(raw_data["creationLog"]),
                entry_log(raw_data["lastModificationLog"]),
                raw_data["comment"],
            ),
        )

    @override
    def get(self, name: str, /) -> AdminUser:
        """Avoid to use multiple times, there is performance issue prefer list()."""
        try:
            raw_ad = next(raw_item for raw_item in self._wrapper.list(self.resource_type) if raw_item["user"] == name)
        except StopIteration as e:
            raise ResourceNotFoundError(self.resource_type, {"user": name}) from e
        return self.raw_data_to_resource(raw_ad)

    @override
    def list(self) -> Iterator[AdminUser]:
        yield from (self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.list(self.resource_type))

    @override
    def delete(self, name: str, /) -> None:
        self._wrapper.delete(self.resource_type, {"username": name})

    @override
    def create(self, name: str, /, *, comment: str = "From python cta-sdk") -> None:
        self._wrapper.create(self.resource_type, {"username": name}, data={"comment": comment})

    @override
    def update(self, name: str, /, *, comment: str | None = None) -> None:
        data = {}
        data |= {} if comment is None else {"comment": comment}
        self._wrapper.update(self.resource_type, {"username": name}, data=data)
