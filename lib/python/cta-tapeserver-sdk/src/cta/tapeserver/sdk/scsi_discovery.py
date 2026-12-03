# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Read-only udev discovery shared by inventory consumers and SCSI controllers.

These functions do not open devices or execute SCSI commands.
Callers must serialize access when sharing a Context between threads.
"""

import logging
import re
from dataclasses import dataclass

from pyudev import Context, Device

LOGGER = logging.getLogger("cta.tapeserver.sdk")


def list_tape_drives(context: Context) -> list[Device]:
    """Enumerate non-rewinding drives, excluding alternate density modes."""
    return [d for d in context.list_devices(subsystem="scsi_tape") if re.fullmatch(r"nst\d+", d.sys_name)]


def list_media_changers(context: Context) -> list[Device]:
    """Enumerate generic SCSI nodes labelled as medium changers by udev."""
    return [
        d
        for d in context.list_devices(subsystem="scsi_generic", SCSI_TYPE="medium changer")
        if re.fullmatch(r"sg\d+", d.sys_name)
    ]


def find_sibling_changer_serial(context: Context, drive_device: Device) -> str | None:
    """Return the common serial of identified changers under the drive's SCSI target.

    Multiple nodes with the same serial identify one library, not an ambiguous association.
    Missing parents, no identified changers or conflicting serials return None.
    Conflicting serials are logged as a warning.
    Other SCSI layouts require external inventory metadata.
    """
    target = drive_device.find_parent(subsystem="scsi", device_type="scsi_target")
    if target is None:
        return None
    serials = {
        serial
        for device in context.list_devices(subsystem="scsi_generic", SCSI_TYPE="medium changer", parent=target)
        if re.fullmatch(r"sg\d+", device.sys_name) and (serial := device.properties.get("ID_SCSI_SERIAL"))
    }
    if len(serials) > 1:
        LOGGER.warning(
            "Cannot associate drive %s with a library: sibling changers have conflicting serials %s",
            drive_device.device_node or drive_device.sys_name,
            ", ".join(sorted(serials)),
        )
    return next(iter(serials)) if len(serials) == 1 else None


@dataclass(frozen=True)
class DriveDevices:
    """The non-rewinding, rewinding and generic udev nodes of one tape drive."""

    nst: Device
    st: Device
    sg: Device


def resolve_drive_devices(context: Context, nst_device: Device) -> DriveDevices:
    """Resolve companion nodes, raising ValueError for missing or ambiguous devices."""
    if nst_device.subsystem != "scsi_tape" or not re.fullmatch(r"nst\d+", nst_device.sys_name):
        raise ValueError(f"Device {nst_device} is not a valid tape drive nst device")
    parent = nst_device.find_parent(subsystem="scsi", device_type="scsi_device")
    if parent is None:
        raise ValueError(f"Cannot find SCSI device for {nst_device.device_node}")
    st = [d for d in context.list_devices(subsystem="scsi_tape", parent=parent) if re.fullmatch(r"st\d+", d.sys_name)]
    sg = list(context.list_devices(subsystem="scsi_generic", parent=parent))
    if len(st) > 1 or len(sg) > 1:
        raise ValueError(
            f"Ambiguous st/sg device nodes for {nst_device.device_node}: found {len(st)} st and {len(sg)} sg nodes"
        )
    if not st or not sg or not all(d.device_node for d in (nst_device, st[0], sg[0])):
        raise ValueError(
            f"Missing st/sg device nodes or device paths for {nst_device.device_node or nst_device.sys_name}"
        )
    return DriveDevices(nst_device, st[0], sg[0])
