# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
from pathlib import Path

import pytest

from system_tests.fixtures.repack import RepackParams
from system_tests.helpers.hosts import CtaCliHost, EosClientHost
from system_tests.helpers.repack import REPACK_VO, get_dest_tape_pools, submit_repack_request

FILES_PER_ROUTE = 5
# Keep a batch for move-and-add after the four limited routing requests.
ROUTING_FILE_COUNT = 5 * FILES_PER_ROUTE


@pytest.fixture(scope="module")
def source_vid(
    repack_setup: None,
    cta_cli: CtaCliHost,
    eos_client: EosClientHost,
    disk_instance_name: str,
    repack_params: RepackParams,
    test_dir: Path,
) -> str:
    vid = cta_cli.find_single_copy_vid(ROUTING_FILE_COUNT)
    if vid is None:
        # A standalone run starts without the preceding repack suite's archive workload.
        eos_client.generate_and_archive_files(
            disk_instance_name,
            test_dir / "routing",
            file_count=ROUTING_FILE_COUNT,
            file_size_kb=repack_params.file_size_kb,
            parallelism=repack_params.process_count,
        )
        vid = cta_cli.get_first_vid_with_single_copy_files(ROUTING_FILE_COUNT)
    return vid


def test_repack_pool_routing_no_repack_route_uses_default(
    cta_cli: CtaCliHost,
    source_vid: str,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """When no REPACK archive route exists, MoveOnly repack must fall back to the DEFAULT route.

    Regression guard: verifies that the routing fix does not break the common case where only
    a DEFAULT archive route is configured.  The destination tape must belong to the DEFAULT
    tape pool and must not be any other pool.
    """
    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            move_only=True,
            max_files_to_select=FILES_PER_ROUTE,
        )

        dest_pools = get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (no-REPACK-route case): {dest_pools}")
        assert len(dest_pools) > 0, "Repack produced no destination tapes"
        assert cta_default_tape_pool in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must be used when no REPACK route is configured; "
            f"got {dest_pools!r}."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")


def test_repack_pool_routing_single_copy_repack_route_overrides_default(
    cta_cli: CtaCliHost,
    source_vid: str,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """A REPACK archive route must override the DEFAULT route for the primary copy (MoveOnly).

    When a storage class has both a DEFAULT and a REPACK archive route for the same copy
    number, a repack must use the REPACK route and must not archive to the DEFAULT pool.

    Regression test for the pgsched bug where moveJobsToDbActiveQueue() overwrote the
    archive-destination pool stored in TAPE_POOL with the retrieve mount's source pool,
    causing transformJobBatchToArchive() to route files to the DEFAULT pool instead of the
    REPACK pool.
    """
    tp_repack = "tp_repack_routing_1copy"

    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_repack} --vo {REPACK_VO} --partialtapesnumber 1 "
        f"--comment 'Temp pool: single-copy REPACK override test'"
    )

    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    dest_tape = next(t for t in all_tapes if t["vid"] != source_vid and not t.get("full", False))
    dest_vid, original_dest_pool = dest_tape["vid"], dest_tape["tapepool"]

    print(f"Moving {dest_vid} -> {tp_repack}; source: {source_vid}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {tp_repack}")
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 1 "
        f"--tapepool {tp_repack} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 1: single-copy override test'"
    )

    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            move_only=True,
            max_files_to_select=FILES_PER_ROUTE,
        )

        dest_pools = get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (single-copy REPACK override): {dest_pools}")
        assert len(dest_pools) > 0, "Repack produced no destination tapes"
        assert tp_repack in dest_pools, (
            f"Expected REPACK pool {tp_repack!r} in {dest_pools!r}. "
            "The REPACK archive route must be used for copy 1, not the DEFAULT route."
        )
        assert cta_default_tape_pool not in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must not appear in {dest_pools!r}: "
            "the REPACK route is defined and must take priority over DEFAULT."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 1 --archiveroutetype REPACK"
        )
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid} --tapepool {original_dest_pool}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack}")


def test_repack_pool_routing_mixed_repack_and_default_routes(
    cta_cli: CtaCliHost,
    source_vid: str,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """When copy 1 has both a DEFAULT and a REPACK archive route, the REPACK route must win.

    This is a move-only variant of the single-copy override test, distinguished by running
    later in the test sequence (after other tapes may have been repacked). It verifies that
    route selection is correct regardless of the tape state accumulated by earlier tests.

    A full MoveAndAddCopies repack is intentionally avoided here: adding copy 2 to all files
    during this test would leave the catalogue with 2-copy files, causing the subsequent
    multi-copy test to find numberOfAdditionalCopies=0 and skip the ALTERNATE_INSERT path
    entirely. Using move_only keeps files at 1 copy so that the next test can exercise copy 2.
    """
    tp_repack_copy1 = "tp_repack_routing_mixed_c1"

    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_repack_copy1} --vo {REPACK_VO} --partialtapesnumber 1 "
        f"--comment 'Temp pool: mixed REPACK/DEFAULT routing test'"
    )

    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    dest_tape = next(t for t in all_tapes if t["vid"] != source_vid and not t.get("full", False))
    dest_vid_c1, orig_pool_c1 = dest_tape["vid"], dest_tape["tapepool"]

    print(f"Moving {dest_vid_c1} -> {tp_repack_copy1}; source: {source_vid}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {tp_repack_copy1}")
    # copy 1: both DEFAULT (existing) and REPACK routes — REPACK must win
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 1 "
        f"--tapepool {tp_repack_copy1} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 1: mixed routing test'"
    )

    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            move_only=True,
            max_files_to_select=FILES_PER_ROUTE,
        )

        dest_pools = get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (mixed REPACK/DEFAULT, move_only): {dest_pools}")

        assert len(dest_pools) > 0, "Repack produced no destination tapes"
        assert tp_repack_copy1 in dest_pools, (
            f"Expected REPACK pool {tp_repack_copy1!r} for copy 1 in {dest_pools!r}. "
            "The REPACK archive route must take priority over DEFAULT for copy 1."
        )
        assert cta_default_tape_pool not in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must not appear in {dest_pools!r}: "
            "copy 1 has a REPACK route that must override DEFAULT."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 1 --archiveroutetype REPACK"
        )
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {orig_pool_c1}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack_copy1}")


def test_repack_pool_routing_multi_copy_all_repack_routes(
    cta_cli: CtaCliHost,
    source_vid: str,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    """All copies must go to their respective REPACK pools when every copy has a REPACK route.

    Copy 1 uses the BASE_INSERT path (TAPE_POOL column in REPACK_RETRIEVE_ACTIVE_QUEUE).
    Copy 2 uses the ALTERNATE_INSERT path (REPACK_REARCHIVE_TAPE_POOLS column).
    Both paths must independently resolve to the correct REPACK pool and must not fall
    back to either DEFAULT pool.
    """
    tp_repack_copy1 = "tp_repack_routing_allrepack_c1"
    tp_default_copy2 = "tp_default_routing_allrepack_c2"
    tp_repack_copy2 = "tp_repack_routing_allrepack_c2"

    for tp, vo in [
        (tp_repack_copy1, REPACK_VO),
        (tp_default_copy2, "vo"),
        (tp_repack_copy2, REPACK_VO),
    ]:
        cta_cli.exec(
            f"cta-admin tapepool add --name {tp} --vo {vo} --partialtapesnumber 1 "
            f"--comment 'Temp pool: all-REPACK routing test'"
        )

    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    other_vids = [t for t in all_tapes if t["vid"] != source_vid and not t.get("full", False)]
    assert len(other_vids) >= 2, "Need at least 2 non-source, non-full tapes for the 2 destination pools"
    dest_vid_c1, orig_pool_c1 = other_vids[0]["vid"], other_vids[0]["tapepool"]
    dest_vid_c2, orig_pool_c2 = other_vids[1]["vid"], other_vids[1]["tapepool"]

    print(f"Moving {dest_vid_c1} -> {tp_repack_copy1}, {dest_vid_c2} -> {tp_repack_copy2}; source: {source_vid}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {tp_repack_copy1}")
    cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c2} --tapepool {tp_repack_copy2}")
    cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 2")

    # copy 1: REPACK overrides existing DEFAULT
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 1 "
        f"--tapepool {tp_repack_copy1} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 1: all-REPACK test'"
    )
    # copy 2: both DEFAULT and REPACK — REPACK must win
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 "
        f"--tapepool {tp_default_copy2} --archiveroutetype DEFAULT "
        f"--comment 'DEFAULT route copy 2: all-REPACK test'"
    )
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 "
        f"--tapepool {tp_repack_copy2} --archiveroutetype REPACK "
        f"--comment 'REPACK route copy 2: all-REPACK test'"
    )

    cta_cli.modify_tape_state(source_vid, "REPACKING")
    try:
        submit_repack_request(
            cta_cli,
            vid_to_repack=source_vid,
            disk_instance_name=disk_instance_name,
            repack_buffer_dir=repack_buffer_dir,
            max_files_to_select=FILES_PER_ROUTE,
        )

        repack_ls = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {source_vid}"))
        repack_req = repack_ls[0]
        assert int(repack_req["archivedFiles"]) == int(repack_req["totalFilesToArchive"]), "Not all files were archived"

        dest_pools = get_dest_tape_pools(cta_cli, source_vid)
        print(f"Destination tape pools (all-REPACK routes): {dest_pools}")

        assert tp_repack_copy1 in dest_pools, (
            f"Expected REPACK pool {tp_repack_copy1!r} for copy 1 in {dest_pools!r}. "
            "BASE_INSERT path: TAPE_POOL must carry the REPACK pool to the archive queue."
        )
        assert cta_default_tape_pool not in dest_pools, (
            f"DEFAULT pool {cta_default_tape_pool!r} must not appear in {dest_pools!r}: "
            "copy 1 has a REPACK route that must override DEFAULT."
        )
        assert tp_repack_copy2 in dest_pools, (
            f"Expected REPACK pool {tp_repack_copy2!r} for copy 2 in {dest_pools!r}. "
            "ALTERNATE_INSERT path: REPACK_REARCHIVE_TAPE_POOLS must carry the REPACK pool."
        )
        assert tp_default_copy2 not in dest_pools, (
            f"DEFAULT pool {tp_default_copy2!r} must not appear for copy 2 in {dest_pools!r}: "
            "a REPACK route is defined for copy 2 and must take priority."
        )
    finally:
        cta_cli.remove_repack_request(source_vid)
        cta_cli.modify_tape_state(source_vid, "ACTIVE")
        cta_cli.exec(f"cta-admin tape ch --vid {source_vid} --full false")
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 1 --archiveroutetype REPACK"
        )
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 2 --archiveroutetype DEFAULT"
        )
        cta_cli.exec(
            f"cta-admin archiveroute rm --storageclass {cta_storage_class} --copynb 2 --archiveroutetype REPACK"
        )
        cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 1")
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c1} --tapepool {orig_pool_c1}")
        cta_cli.exec(f"cta-admin tape ch --vid {dest_vid_c2} --tapepool {orig_pool_c2}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack_copy1}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_default_copy2}")
        cta_cli.exec(f"cta-admin tapepool rm --name {tp_repack_copy2}")


# Keep this test for last - it adds new tapepools and archive routes
def test_repack_move_and_add_copies(
    cta_cli: CtaCliHost,
    source_vid: str,
    disk_instance_name: str,
    repack_buffer_dir: Path,
    postgres_scheduler_enabled: bool,
    cta_storage_class: str,
    cta_default_tape_pool: str,
) -> None:
    if not postgres_scheduler_enabled:
        # - The `repackMoveAndAddCopies` test has been problematic (frequent CI failures) due to a difficult-to-debug
        # bug in the object store scheduler:
        # - Despite the repack completing successfully (original tape is empty and all files have been moved to the new
        # tapes),
        #       CTA fails to update the `repack` object, which causes the test to fail.
        #     - This should be fixed once we deprecate the object store backend and move to the new scheduler.
        #   - For more info check:
        #     - https://gitlab.cern.ch/cta/CTA/-/issues/990
        #     - https://gitlab.cern.ch/cta/CTA/-/issues/1114#note_9462287

        pytest.skip("Test test_repack_move_and_add_copies does not work reliably with the objectstore")

    tp_dest1_default = "systest2_default"
    tp_dest2_default = "systest3_default"
    tp_dest2_repack = "systest3_repack"

    print(f"Creating 2 destination tapepools: {tp_dest1_default} and {tp_dest2_default}")
    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_dest1_default} --vo vo --partialtapesnumber 2 "
        f"--comment 'Temp {tp_dest1_default} tapepool'"
    )
    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_dest2_default} --vo vo --partialtapesnumber 2 "
        f"--comment 'Temp {tp_dest2_default} tapepool'"
    )
    print(f"Creating 1 destination tapepool for repack: {tp_dest2_repack} (will override {tp_dest2_default})")
    cta_cli.exec(
        f"cta-admin tapepool add --name {tp_dest2_repack} --vo {REPACK_VO} --partialtapesnumber 2 "
        f"--comment 'Temp {tp_dest2_repack} repack tapepool'"
    )

    print("Creating archive routes for adding additional file copies")
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 2 --tapepool "
        f"{tp_dest1_default} --comment 'ArchiveRoute2_default'"
    )
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 3 --tapepool "
        f"{tp_dest2_default} --archiveroutetype DEFAULT --comment 'ArchiveRoute3_default'"
    )
    cta_cli.exec(
        f"cta-admin archiveroute add --storageclass {cta_storage_class} --copynb 3 --tapepool "
        f"{tp_dest2_repack} --archiveroutetype REPACK --comment 'ArchiveRoute3_repack'"
    )

    print("Changing the tapepool of tapes")
    all_tapes = json.loads(cta_cli.exec_with_output("cta-admin --json tape ls --all"))
    all_vids = [tape["vid"] for tape in all_tapes]
    assert len(all_vids) > 0

    all_tape_pools = json.loads(cta_cli.exec_with_output("cta-admin --json tapepool ls"))
    assert len(all_tape_pools) > 0

    nb_tapes_per_tape_pool = int(len(all_vids) / len(all_tape_pools))

    print("Redistributing tapes across remaining tape pools, keeping the first tape pool unchanged.")
    tape_pool_index = 1
    start = nb_tapes_per_tape_pool + (len(all_vids) % len(all_tape_pools))
    for count_changing, vid in enumerate(all_vids[start:], start=1):
        tape_pool = all_tape_pools[tape_pool_index]["name"]
        cta_cli.exec(f"cta-admin tape ch --vid {vid} --tapepool {tape_pool}")

        if count_changing % nb_tapes_per_tape_pool == 0:
            tape_pool_index += 1

    print(f"Changing the storage class {cta_storage_class} nb copies")
    cta_cli.exec(f"cta-admin storageclass ch --name {cta_storage_class} --numberofcopies 3")

    cta_cli.set_all_drives_up(wait=False)

    cta_cli.modify_tape_state(source_vid, "REPACKING")
    print(f'Launching the repack "Move and add copies" test on VID {source_vid}')
    submit_repack_request(
        cta_cli,
        vid_to_repack=source_vid,
        disk_instance_name=disk_instance_name,
        repack_buffer_dir=repack_buffer_dir,
    )
    repack_ls_json = json.loads(cta_cli.exec_with_output(f"cta-admin --json repack ls --vid {source_vid}"))
    repack_request = repack_ls_json[0]
    archived_files = int(repack_request["archivedFiles"])
    retrieved_files = int(repack_request["retrievedFiles"])
    total_files_to_retrieve = int(repack_request["totalFilesToRetrieve"])
    total_files_to_archive = int(repack_request["totalFilesToArchive"])

    assert retrieved_files == total_files_to_retrieve
    assert archived_files == total_files_to_archive

    print(
        "Checking that 2 copies were to the default tape pool (archive route 1 and 2) and 1 copy "
        "to repack tape pool (archive route 3)"
    )

    tape_pool_list = get_dest_tape_pools(cta_cli, source_vid)
    assert cta_default_tape_pool in tape_pool_list
    assert tp_dest1_default in tape_pool_list
    assert tp_dest2_repack in tape_pool_list

    cta_cli.remove_repack_request(source_vid)
    cta_cli.modify_tape_state(source_vid, "ACTIVE")
    cta_cli.reclaim_tape(source_vid)
