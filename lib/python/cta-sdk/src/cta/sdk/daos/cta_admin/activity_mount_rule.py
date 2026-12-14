# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from typing import Any, override

from cta.sdk.daos.cta_admin._convert import entry_log
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import ActivityMountRuleDao
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import ActivityMountRule, Metadata


class ActivityMountRuleDaoCtaAdmin(ActivityMountRuleDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "activitymountrule"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> ActivityMountRule:
        return ActivityMountRule(
            user_name=raw_data["activityMountRule"],
            disk_instance_name=raw_data["diskInstance"],
            regex=raw_data["activityRegex"],
            mount_policy_name=raw_data["mountPolicy"],
            metadata=Metadata(
                entry_log(raw_data["creationLog"]),
                entry_log(raw_data["lastModificationLog"]),
                raw_data["comment"],
            ),
        )

    @override
    def get(self, user_name: str, disk_instance_name: str, regex: str, /) -> ActivityMountRule:
        """Avoid to use multiple times, there is performance issue prefer list()."""
        try:
            raw_amr = next(
                raw_item
                for raw_item in self._wrapper.list(self.resource_type)
                if raw_item["activityMountRule"] == user_name
                and raw_item["diskInstance"] == disk_instance_name
                and raw_item["activityRegex"] == regex
            )
        except StopIteration as e:
            raise ResourceNotFoundError(
                self.resource_type,
                {"activityMountRule": user_name, "diskInstance": disk_instance_name, "activityRegex": regex},
            ) from e

        return self.raw_data_to_resource(raw_amr)

    @override
    def list(self) -> Iterator[ActivityMountRule]:
        yield from (self.raw_data_to_resource(raw_item) for raw_item in self._wrapper.list(self.resource_type))

    @override
    def delete(self, user_name: str, disk_instance_name: str, regex: str, /) -> None:
        self._wrapper.delete(
            self.resource_type, {"name": user_name, "instance": disk_instance_name, "activityregex": regex}
        )

    @override
    def create(
        self,
        user_name: str,
        disk_instance_name: str,
        regex: str,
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
                "activityregex": regex,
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
        regex: str,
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
                "activityregex": regex,
            },
            data=data,
        )
