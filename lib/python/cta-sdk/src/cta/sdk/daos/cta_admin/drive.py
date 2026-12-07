# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Iterator
from datetime import timedelta
from typing import Any, override

from cta.sdk.daos.cta_admin._wrapper import FLAG, CtaAdminWrapper
from cta.sdk.daos.protocols import DriveDao
from cta.sdk.models import (
    Drive,
    DriveConfig,
    DriveMetadata,
    DriveOperatingState,
    MountType,
    TapeSession,
    TapeSessionState,
)

# cta-admin mount types; `NO_MOUNT` means the drive has no tape session.
_MOUNT_TYPES: dict[str, MountType] = {
    "ARCHIVE_FOR_USER": MountType.ARCHIVE,
    "ARCHIVE_FOR_REPACK": MountType.ARCHIVE,
    "ARCHIVE_ALL_TYPES": MountType.ARCHIVE,
    "RETRIEVE": MountType.RETRIEVE,
    "LABEL": MountType.LABEL,
}


class DriveDaoCtaAdmin(DriveDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "drive"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> Drive:
        drive = Drive(
            name=raw_data["driveName"],
            logical_library_name=raw_data["logicalLibrary"],
            host_name=raw_data["host"],
            desired_state=DriveOperatingState[raw_data["desiredDriveState"]],
            state=DriveOperatingState.DOWN if raw_data["driveStatus"] == "DOWN" else DriveOperatingState.UP,
            state_reason=raw_data["reason"],
            device_path=raw_data["devFileName"],
            physical_library_name=raw_data["physicalLibrary"],
            physical_library_slot=raw_data["rawLibrarySlot"],
            tape_session=None,
            state_change_age=timedelta(seconds=int(raw_data["driveStatusSince"])),
            config=DriveConfig(
                {f"{item['category']}.{item['key']}": item["value"] for item in raw_data["driveConfig"]}
            ),
            metadata=DriveMetadata(
                last_refresh_age=timedelta(seconds=int(raw_data["timeSinceLastUpdate"])),
                cta_version=raw_data["ctaVersion"],
                scheduler_namespace=raw_data["schedulerBackendName"],
                comment=raw_data["comment"],
            ),
        )

        if raw_data["mountType"] != "NO_MOUNT":
            drive.tape_session = TapeSession(
                id=int(raw_data["sessionId"]),
                vid=raw_data["vid"],
                tape_pool_name=raw_data["tapepool"],
                mount_type=_MOUNT_TYPES[raw_data["mountType"]],
                file_transferred_count=int(raw_data["filesTransferredInSession"]),
                byte_transferred_count=int(raw_data["bytesTransferredInSession"]),
                virtual_organization_name=raw_data["vo"],
                state=TapeSessionState[
                    {"DRAININGTODISK": "DRAINING_TO_DISK", "CLEANINGUP": "CLEANING_UP"}.get(
                        raw_data["driveStatus"], raw_data["driveStatus"]
                    )
                ],
                duration=timedelta(seconds=int(raw_data["driveStatusSince"])),
            )

        return drive

    @override
    def get(self, name: str, /) -> Drive:
        return self.raw_data_to_resource(self._wrapper.get(self.resource_type, name))

    @override
    def list(self, /, *, all: bool = False) -> Iterator[Drive]:
        yield from (
            self.raw_data_to_resource(raw_item)
            for raw_item in self._wrapper.list(self.resource_type, {"all": FLAG} if all else {})
        )

    @override
    def delete(self, name: str, /, *, force: bool = False) -> None:
        self._wrapper.delete(self.resource_type, name, {"force": FLAG} if force else {})

    @override
    def update(self, name: str, /, *, comment: str | None = None) -> None:
        data = {}
        data |= {} if comment is None else {"comment": comment}
        self._wrapper.update(self.resource_type, name, data)

    @override
    def down(self, name: str, /, *, reason: str, force: bool = False) -> None:
        data = {"reason": reason}
        data |= {"force": FLAG} if force else {}
        self._wrapper.put_down(self.resource_type, name, data)

    @override
    def up(self, name: str, /, *, reason: str | None = None) -> None:
        data = {}
        data |= {} if reason is None else {"reason": reason}
        self._wrapper.put_up(self.resource_type, name, data)
