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
_MOUNT_TYPES: dict[str, MountType | None] = {
    "NO_MOUNT": None,
    "ARCHIVE_FOR_USER": MountType.ARCHIVE,
    "ARCHIVE_FOR_REPACK": MountType.ARCHIVE,
    "ARCHIVE_ALL_TYPES": MountType.ARCHIVE,
    "RETRIEVE": MountType.RETRIEVE,
    "LABEL": MountType.LABEL,
}

# cta-admin drive statuses; `None` for those of a drive without a tape session, whatever its mount type.
_SESSION_STATES: dict[str, TapeSessionState | None] = {
    "DOWN": None,
    "UP": None,
    "PROBING": None,
    "SHUTDOWN": None,
    **{state.name: state for state in TapeSessionState},
    "DRAININGTODISK": TapeSessionState.DRAINING_TO_DISK,
    "CLEANINGUP": TapeSessionState.CLEANING_UP,
}


class DriveDaoCtaAdmin(DriveDao):
    def __init__(self, cta_admin_wrapper: CtaAdminWrapper):
        self._wrapper = cta_admin_wrapper

    @property
    def resource_type(self) -> str:
        return "drive"

    @staticmethod
    def raw_data_to_resource(raw_data: dict[str, Any]) -> Drive:
        """Convert a cta-admin drive record.

        Raises:
            KeyError: If the drive status or the mount type is unknown.
        """
        # Looked up unconditionally, to reject unknown values even when there is no tape session.
        mount_type = _MOUNT_TYPES[raw_data["mountType"]]
        session_state = _SESSION_STATES[raw_data["driveStatus"]]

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

        if mount_type is not None and session_state is not None:
            drive.tape_session = TapeSession(
                id=int(raw_data["sessionId"]),
                vid=raw_data["vid"],
                tape_pool_name=raw_data["tapepool"],
                mount_type=mount_type,
                file_transferred_count=int(raw_data["filesTransferredInSession"]),
                byte_transferred_count=int(raw_data["bytesTransferredInSession"]),
                virtual_organization_name=raw_data["vo"],
                state=session_state,
                duration=timedelta(seconds=int(raw_data["sessionElapsedTime"])),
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
    def update(self, name: str, /, *, comment: str) -> None:
        self._wrapper.update(self.resource_type, name, {"comment": comment})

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
