# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from collections.abc import Callable
from unittest.mock import MagicMock

import pytest
from cta.tapeserver.sdk.scsi_discovery import find_sibling_changer_serial, list_tape_drives, resolve_drive_devices


def test_companions_belong_to_the_selected_drive(
    device_factory: Callable[..., MagicMock], make_context: Callable[[list[MagicMock]], MagicMock]
) -> None:
    nodes: list[MagicMock] = []
    drives: list[MagicMock] = []
    for index in (2, 7):
        parent = object()
        for name, subsystem in (
            (f"nst{index}", "scsi_tape"),
            (f"st{index}", "scsi_tape"),
            (f"sg{index}", "scsi_generic"),
        ):
            node = device_factory(sys_name=name, subsystem=subsystem, device_node=f"/dev/{name}", parent=parent)
            nodes.append(node)
            if name.startswith("nst"):
                drives.append(node)
    nodes.append(device_factory(sys_name="nst2m", parent=drives[0].parent))
    context = make_context(nodes)
    assert set(list_tape_drives(context)) == set(drives)
    selected = resolve_drive_devices(context, drives[1])
    assert [d.device_node for d in (selected.nst, selected.st, selected.sg)] == ["/dev/nst7", "/dev/st7", "/dev/sg7"]

    extra = device_factory(sys_name="sg9", subsystem="scsi_generic", parent=drives[1].parent)
    with pytest.raises(ValueError, match="Ambiguous"):
        resolve_drive_devices(make_context([*nodes, extra]), drives[1])
    with pytest.raises(ValueError, match="Missing"):
        resolve_drive_devices(make_context([drives[1]]), drives[1])


def test_sibling_changer_requires_a_parent_and_consistent_identified_serials(
    device_factory: Callable[..., MagicMock],
    make_context: Callable[[list[MagicMock]], MagicMock],
) -> None:
    target = object()
    drive = device_factory(parent=target)
    changer = device_factory(
        sys_name="sg1",
        subsystem="scsi_generic",
        parent=target,
        properties={"SCSI_TYPE": "medium changer", "ID_SCSI_SERIAL": "library-1"},
    )
    context = make_context([drive, changer])
    assert find_sibling_changer_serial(context, drive) == "library-1"
    other = device_factory(
        sys_name="sg2",
        subsystem="scsi_generic",
        parent=target,
        properties={"SCSI_TYPE": "medium changer", "ID_SCSI_SERIAL": "library-2"},
    )
    assert find_sibling_changer_serial(make_context([drive, changer, other]), drive) is None
    other._properties_dict["ID_SCSI_SERIAL"] = "library-1"
    assert find_sibling_changer_serial(make_context([drive, changer, other]), drive) == "library-1"
    assert find_sibling_changer_serial(make_context([drive]), drive) is None
    drive.find_parent.return_value = None
    assert find_sibling_changer_serial(context, drive) is None
