# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
import shlex
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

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

    # Every virtual library carries the same shared media-type definitions.
    virtual_drive = next((taped for taped in env.cta_taped if taped.is_stress_mode), None)
    if virtual_drive:
        for name, media_type in virtual_drive.read_virtual_media_types().items():
            add_media_type(name=name, capacity=media_type.capacity_bytes, cartridge=media_type.cartridge)


def test_register_logical_libraries_in_catalogue(env: TestEnv, cta_tools_cli: CtaToolsCliHost) -> None:
    logical_library_names_in_use = sorted({taped.logical_library_name for taped in env.cta_taped})
    print("Using logical libraries:")
    for logical_library_name in logical_library_names_in_use:
        print(f"  - {logical_library_name}")

    for logical_library_name in logical_library_names_in_use:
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


@dataclass
class Tape:
    vid: str
    media_type: str
    logical_library: str


@pytest.fixture(scope="session")
def tape_inventory(env: TestEnv) -> list[Tape]:
    """Discover tapes and their catalogue assignments for both drive backends."""
    hardware_libraries = [taped.logical_library_name for taped in env.cta_taped if not taped.is_stress_mode]
    hardware_vids = CtaRmcdHost.list_all_tapes_in_libraries(env.cta_rmcd)
    if hardware_vids and not hardware_libraries:
        raise ValueError("Hardware tapes were discovered, but no hardware drives are configured")

    # Preserve the hardware allocation policy: one library entry per configured drive.
    tapes = [
        Tape(vid=vid, media_type="LTO8", logical_library=hardware_libraries[index % len(hardware_libraries)])
        for index, vid in enumerate(hardware_vids)
    ]

    # Read each virtual library once, regardless of how many drives it contains.
    virtual_libraries: dict[str, CtaTapedHost] = {}
    for taped in env.cta_taped:
        if taped.is_stress_mode:
            virtual_libraries.setdefault(taped.logical_library_name, taped)
    for library, taped in sorted(virtual_libraries.items()):
        conf = taped.read_stress_library_conf()
        for media_type in conf.media_types:
            tapes.extend(
                Tape(vid=f"{media_type.vid_prefix}{index:04d}", media_type=media_type.name, logical_library=library)
                for index in range(1, media_type.count + 1)
            )
    return tapes


def test_register_tapes_in_catalogue(
    tape_inventory: list[Tape],
    cta_tools_cli: CtaToolsCliHost,
    cta_default_tape_pool: str,
) -> None:
    for tape in tape_inventory:
        print(f"Registering tape {tape.vid} in logical library {tape.logical_library}")
        cta_tools_cli.exec(
            "cta-admin tape add "
            f"--mediatype {shlex.quote(tape.media_type)} "
            "--purchaseorder order "
            "--vendor vendor "
            f"--logicallibrary {shlex.quote(tape.logical_library)} "
            f"--tapepool {shlex.quote(cta_default_tape_pool)} "
            f"--vid {shlex.quote(tape.vid)} "
            "--full false "
            "--comment ctasystest"
        )


# =========================================================================
#  Tape infrastructure initialisation
# =========================================================================


def test_reset_tapes(env: TestEnv) -> None:
    for rmcd in env.cta_rmcd:
        rmcd.unload_tapes()


def test_label_tapes(env: TestEnv, cta_tools_cli: CtaToolsCliHost) -> None:
    drives_by_library: dict[str, list[CtaTapedHost]] = {}
    for taped in env.cta_taped:
        drives_by_library.setdefault(taped.logical_library_name, []).append(taped)

    tapes_by_library: dict[str, list[str]] = {}
    for tape in json.loads(cta_tools_cli.exec_with_output("cta-admin --json tape ls --all")):
        tapes_by_library.setdefault(tape["logicalLibrary"], []).append(tape["vid"])

    assert drives_by_library, "No tape drives found in the deployment"
    assert tapes_by_library.keys() <= drives_by_library.keys(), "Some tape libraries have no configured drives"
    # A drive can only label tapes belonging to its own logical library.
    with ThreadPoolExecutor(max_workers=len(env.cta_taped)) as pool:
        futures = []
        for library, tapes in tapes_by_library.items():
            drives = drives_by_library[library]
            tapes.sort()
            for index, drive in enumerate(drives):
                futures.append(pool.submit(drive.label_tapes, tapes[index :: len(drives)]))
        for future in futures:
            future.result()


def test_set_all_drives_up(cta_tools_cli: CtaToolsCliHost) -> None:
    assert cta_tools_cli.exec_with_output("cta-admin --json drive ls") != "[]", "No drives found in CTA"
    cta_tools_cli.set_all_drives_up()
