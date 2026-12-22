# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
import shlex
from concurrent.futures import ThreadPoolExecutor

import pytest

from system_tests.helpers.hosts import CtaRmcdHost, CtaTapedHost, CtaToolsBackendHost, CtaToolsCliHost, DiskInstanceHost
from system_tests.helpers.test_env import TestEnv

# =========================================================================
#  Authentication
# =========================================================================


# Should not be necessary once we rely only on JWT
def test_kinit_cta_admin(env: TestEnv, krb5_realm: str) -> None:
    for cta_tools_cli in env.cta_tools_cli:
        cta_tools_cli.exec(f"kinit -kt /root/ctaadmin1.keytab ctaadmin1@{krb5_realm}")


# =========================================================================
#  Catalogue initialization
# =========================================================================


def test_verify_catalogue(cta_tools_backend: CtaToolsBackendHost) -> None:
    cta_tools_backend.verify_schema()


def test_add_admins(cta_tools_backend: CtaToolsBackendHost, cta_tools_cli: CtaToolsCliHost) -> None:
    cta_tools_backend.exec(
        "cta-catalogue-admin-user-create /etc/cta/cta-catalogue.conf --username ctaadmin1 --comment ctaadmin1"
    )
    print("Adding user ctaadmin2 as CTA admin")
    cta_tools_cli.exec("cta-admin admin add --username ctaadmin2 --comment ctaadmin2")


def test_version_info(cta_tools_cli: CtaToolsCliHost) -> None:
    print("Versions:")
    cta_tools_cli.exec("cta-admin --json version | jq")


def test_add_media_types(env: TestEnv, cta_tools_cli: CtaToolsCliHost) -> None:
    def add_media_type(
        *,
        name: str,
        capacity: int,
        cartridge: str,
        density: int | None = None,
        comment: str = "System-test media type",
    ) -> None:
        command = [
            "cta-admin",
            "mediatype",
            "add",
            "--name",
            name,
            "--capacity",
            str(capacity),
            "--cartridge",
            cartridge,
            "--comment",
            comment,
        ]
        if density is not None:
            command.extend(["--primarydensitycode", str(density)])
        cta_tools_cli.exec(shlex.join(command))

    # Register the standard media types even when the deployment only uses virtual drives.
    media_types = [
        ("3592JC7T", 7_000_000_000_000, 84, "3592JC", "IBM 3592JC cartridge formatted at 7 TB"),
        ("3592JD15T", 15_000_000_000_000, 85, "3592JD", "IBM 3592JD cartridge formatted at 15 TB"),
        ("3592JE20T", 20_000_000_000_000, 87, "3592JE", "IBM 3592JE cartridge formatted at 20 TB"),
        ("3592JF50T", 50_000_000_000_000, 89, "3592JF", "IBM 3592JF cartridge formatted at 50 TB"),
        ("LTO7M", 9_000_000_000_000, 93, "LTO-7", "LTO-7 M8 cartridge formatted at 9 TB"),
        ("LTO8", 12_000_000_000_000, 94, "LTO-8", "LTO-8 cartridge formatted at 12 TB"),
        ("LTO9", 18_000_000_000_000, 96, "LTO-9", "LTO-9 cartridge formatted at 18 TB"),
        ("LTO10S", 30_000_000_000_000, 98, "LTO-10", "LTO-10 standard cartridge formatted at 30 TB"),
    ]
    for name, capacity, density, cartridge, comment in media_types:
        add_media_type(name=name, capacity=capacity, density=density, cartridge=cartridge, comment=comment)

    # All virtual tape daemons share the same media type configuration. Read it from one daemon.
    virtual_drive = next((taped for taped in env.cta_taped if taped.is_virtual), None)
    if virtual_drive:
        for media_type in virtual_drive.read_virtual_media_types():
            add_media_type(
                name=media_type["name"], capacity=media_type["capacity_bytes"], cartridge=media_type["cartridge"]
            )


@pytest.fixture(scope="module")
def drives_by_logical_library(env: TestEnv) -> dict[str, list[CtaTapedHost]]:
    logical_libraries: dict[str, list[CtaTapedHost]] = {}
    for drive in env.cta_taped:
        logical_libraries.setdefault(drive.logical_library_name, []).append(drive)
    return logical_libraries


def test_register_logical_libraries_in_catalogue(
    drives_by_logical_library: dict[str, list[CtaTapedHost]], cta_tools_cli: CtaToolsCliHost
) -> None:
    for logical_library_name in sorted(drives_by_logical_library):
        print(f"Registering logical library {logical_library_name}")
        comment = f"ctasystest logical library {logical_library_name} was registered in the catalogue"
        add_ll_cmd = f"cta-admin logicallibrary add   --name {logical_library_name}   --comment '{comment}'"
        cta_tools_cli.exec(add_ll_cmd)


def test_configure_disk_instance_in_catalogue(
    disk_instance: DiskInstanceHost,
    cta_tools_cli: CtaToolsCliHost,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    disk_instance_name = disk_instance.instance_name
    commands = [
        f"cta-admin diskinstance add --name {disk_instance_name} --comment 'Disk instance'",
        (
            "cta-admin virtualorganization add --vo vo --readmaxdrives 1 --writemaxdrives 1 "
            f"--diskinstance {disk_instance_name} --comment 'VO for system tests'"
        ),
        (f"cta-admin storageclass add --name {cta_storage_class} --numberofcopies 1 --vo vo --comment ctasystest"),
        (f"cta-admin tapepool add --name {cta_default_tape_pool} --vo vo --partialtapesnumber 5 --comment ctasystest"),
        (
            f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 1 "
            f"--tapepool {cta_default_tape_pool} --comment ctasystest"
        ),
        (
            "cta-admin mountpolicy add --name ctasystest --archivepriority 1 --minarchiverequestage 1 "
            "--retrievepriority 1 --minretrieverequestage 1 --comment ctasystest"
        ),
        (
            f"cta-admin requestermountrule add --instance {disk_instance_name} --name adm "
            "--mountpolicy ctasystest --comment ctasystest"
        ),
        (
            f"cta-admin groupmountrule add --instance {disk_instance_name} --name {disk_instance.archive_group} "
            "--mountpolicy ctasystest --comment ctasystest"
        ),
        (
            f"cta-admin groupmountrule add --instance {disk_instance_name} --name powerusers "
            "--mountpolicy ctasystest --comment ctasystest"
        ),
        (
            f"cta-admin activitymountrule add --instance {disk_instance_name} --name powerusers "
            "--activityregex '^T0Reprocess$' --mountpolicy ctasystest --comment ctasystest"
        ),
    ]
    for command in commands:
        cta_tools_cli.exec(command)


def test_register_tapes_in_catalogue(
    cta_tools_cli: CtaToolsCliHost,
    cta_default_tape_pool: str,
    env: TestEnv,
    drives_by_logical_library: dict[str, list[CtaTapedHost]],
) -> None:
    def add_tape(*, vid: str, media_type: str, logical_library: str) -> None:
        print(f"Registering tape {vid} in logical library {logical_library}")
        cta_tools_cli.exec(
            "cta-admin tape add "
            f"--mediatype {shlex.quote(media_type)} "
            "--purchaseorder order "
            "--vendor vendor "
            f"--logicallibrary {shlex.quote(logical_library)} "
            f"--tapepool {shlex.quote(cta_default_tape_pool)} "
            f"--vid {shlex.quote(vid)} "
            "--full false "
            "--comment ctasystest"
        )

    # Assign the tapes listed by cta-smc to drives in round-robin order.
    # Each logical library gets one share per drive.
    hardware_vids = CtaRmcdHost.list_all_tapes_in_libraries(env.cta_rmcd)
    hardware_logical_libraries = [taped.logical_library_name for taped in env.cta_taped if not taped.is_virtual]
    if hardware_vids and not hardware_logical_libraries:
        raise ValueError("Hardware tapes were discovered, but no hardware drives are configured")

    # Assume LTO8 for mhvtl. cta-smc omits the barcode suffix that identifies the cartridge type.
    # Reading the cartridge attributes with sg_read_attr would require mounting each tape first.
    for index, vid in enumerate(hardware_vids):
        add_tape(
            vid=vid,
            media_type="LTO8",
            logical_library=hardware_logical_libraries[index % len(hardware_logical_libraries)],
        )

    # Read the inventory from one drive per logical library. All its virtual drives share the same slots.
    for logical_library, drives in sorted(drives_by_logical_library.items()):
        drive = drives[0]
        if not drive.is_virtual:
            continue
        for vid, media_type in sorted(drive.read_virtual_tapes_in_slots().items()):
            add_tape(vid=vid, media_type=media_type, logical_library=logical_library)


# =========================================================================
#  Tape infrastructure initialisation
# =========================================================================


def test_reset_tapes(env: TestEnv) -> None:
    for rmcd in env.cta_rmcd:
        rmcd.unload_tapes()


def test_label_tapes(
    env: TestEnv, cta_tools_cli: CtaToolsCliHost, drives_by_logical_library: dict[str, list[CtaTapedHost]]
) -> None:
    tapes = json.loads(cta_tools_cli.exec_with_output("cta-admin --json tape ls --all"))

    with ThreadPoolExecutor(max_workers=len(env.cta_taped)) as pool:
        futures = []
        # Distribute the labelling work across the drives in each logical library.
        for logical_library, drives in drives_by_logical_library.items():
            vids = sorted(tape["vid"] for tape in tapes if tape["logicalLibrary"] == logical_library)
            for index, drive in enumerate(drives):
                futures.append(pool.submit(drive.label_tapes, vids[index :: len(drives)]))
        for future in futures:
            future.result()


def test_set_all_drives_up(cta_tools_cli: CtaToolsCliHost) -> None:
    assert cta_tools_cli.exec_with_output("cta-admin --json drive ls") != "[]", "No drives found in CTA"
    cta_tools_cli.set_all_drives_up()
