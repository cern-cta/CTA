# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import entry_log
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import UserMountRuleDao
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import Metadata, UserMountRule


class UserMountRuleDaoCtaAdmin(UserMountRuleDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "requestermountrule"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> UserMountRule:
        return UserMountRule(
            raw_data["requesterMountRule"],
            raw_data["diskInstance"],
            mount_policy_name=raw_data["mountPolicy"],
            metadata=Metadata(
                entry_log(raw_data["creationLog"]),
                entry_log(raw_data["lastModificationLog"]),
                raw_data["comment"],
            ),
        )

    @override
    def get(self, user_name: str, disk_instance_name: str, /) -> UserMountRule:
        """Avoid to use multiple times, there is performance issue prefer list()."""
        try:
            raw_gmr = next(
                raw_item
                for raw_item in self._wrapper.list(self.resource_type)
                if raw_item["requesterMountRule"] == user_name and raw_item["diskInstance"] == disk_instance_name
            )
        except StopIteration as e:
            raise ResourceNotFoundError(
                self.resource_type, {"requesterMountRule": user_name, "diskInstance": disk_instance_name}
            ) from e
        return self.raw_data_to_resource(raw_gmr)

    @override
    def list(self) -> Iterator[UserMountRule]:
        yield from (self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.list(self.resource_type))

    @override
    def delete(self, user_name: str, disk_instance_name: str, /) -> None:
        self._wrapper.delete(self.resource_type, {"name": user_name, "instance": disk_instance_name})

    @override
    def create(
        self,
        user_name: str,
        disk_instance_name: str,
        /,
        *,
        mount_policy_name: str,
        comment: str,
    ) -> None:
        self._wrapper.create(
            self.resource_type,
            {
                "name": user_name,
                "instance": disk_instance_name,
            },
            data={
                "mountpolicy": mount_policy_name,
                "comment": comment,
            },
        )

    @override
    def update(
        self,
        user_name: str,
        disk_instance_name: str,
        /,
        *,
        mount_policy_name: str | None = None,
        comment: str | None = None,
    ) -> None:
        data = {}
        data |= {} if mount_policy_name is None else {"mountpolicy": mount_policy_name}
        data |= {} if comment is None else {"comment": comment}

        self._wrapper.update(
            self.resource_type,
            {
                "name": user_name,
                "instance": disk_instance_name,
            },
            data=data,
        )
