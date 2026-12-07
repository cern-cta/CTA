# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
import shlex
from concurrent.futures import ThreadPoolExecutor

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
    # Every virtual library carries the same shared media-type definitions.
    virtual_drive = next((taped for taped in env.cta_taped if taped.is_stress_mode), None)
    virtual_media_types = virtual_drive.read_virtual_media_types() if virtual_drive else {}
    definitions = [
        *media_types,
        *(
            (name, capacity, None, "STRESS", "Virtual stress-test tape")
            for name, capacity in virtual_media_types.items()
        ),
    ]
    for name, capacity, density, cartridge, comment in definitions:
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


def test_register_logical_libraries_in_catalogue(env: TestEnv, cta_tools_cli: CtaToolsCliHost) -> None:
    # Stress-mode tapeds use a virtual library registered by setup_stress_drives_test.py.
    real_tapeds = [t for t in env.cta_taped if not t.is_stress_mode]
    logical_library_names_in_use = {taped.logical_library_name for taped in real_tapeds}
    print("Using logical libraries:")
    for logical_library_name in logical_library_names_in_use:
        print(f"  - {logical_library_name}")

    library_devices_in_use: list[str] = [rmcd.library_device for rmcd in env.cta_rmcd]
    print("Using library devices:")
    for lib in library_devices_in_use:
        print(f"  - {lib}")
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


def test_register_tapes_per_logical_library_in_catalogue(
    env: TestEnv,
    cta_tools_cli: CtaToolsCliHost,
    cta_default_tape_pool: str,
) -> None:
    logical_library_names = [taped.logical_library_name for taped in env.cta_taped if not taped.is_stress_mode]
    tapes = CtaRmcdHost.list_all_tapes_in_libraries(env.cta_rmcd)

    print("Using tapes:")
    for tape in tapes:
        print(f"  - {tape}")

    for index, tape in enumerate(tapes):
        logical_library = logical_library_names[index % len(logical_library_names)]
        cta_tools_cli.exec(
            "cta-admin tape add "
            "--mediatype LTO8 "
            "--purchaseorder order "
            "--vendor vendor "
            f"--logicallibrary {logical_library} "
            f"--tapepool {cta_default_tape_pool} "
            f"--vid {tape} "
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
