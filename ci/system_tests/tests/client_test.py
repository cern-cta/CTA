# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
import re
import shlex
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

import pytest
from packaging.version import Version

from system_tests.helpers.hosts import (
    EOS_TAPE_FILESYSTEM_ID,
    CtaCliHost,
    EosClientHost,
    EosMgmHost,
)
from system_tests.helpers.hosts.disk.eos_client_host import prepare_response_for_path
from system_tests.helpers.test_config import TestConfig as SystemTestConfig

# =========================================================================
#  Helpers
# =========================================================================


@dataclass
class ClientParams:
    file_count: int
    file_size_kb: int
    process_count: int


@dataclass
class PrepareTestPaths:
    tape_file: Path
    no_prepare_dir: Path
    missing_dir: Path


@pytest.fixture(scope="module")
def client_params(test_config: SystemTestConfig) -> ClientParams:
    client_config = test_config["tests"]["client"]
    assert client_config["file_count"] > 0, "At least one file is required for the archive workflow"
    return ClientParams(
        file_count=client_config["file_count"],
        file_size_kb=client_config["file_size_kb"],
        process_count=client_config["process_count"],
    )


@pytest.fixture(scope="module")
def archive_directory(test_dir: Path) -> Path:
    # Keep one shared archive directory for archive, retrieve, evict, and abort tests.
    return test_dir / "archive"


@pytest.fixture(scope="class")
def prepare_test_paths(
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    test_dir: Path,
) -> PrepareTestPaths:
    no_prepare_dir = test_dir / "no_prepare"
    missing_dir = test_dir / "none"
    eos_mgm.exec(f"eos mkdir -p '{no_prepare_dir}'")
    eos_mgm.exec(
        f"eos attr set sys.acl=g:eosusers:rwx!d,u:poweruser1:rwx+d,u:poweruser2:rwx+d,z:'!'u'!'d '{no_prepare_dir}'"
    )
    cta_cli.set_all_drives_up()
    tape_file = eos_client.generate_and_archive_file(
        disk_instance_name, test_dir / "idempotent_prepare", append_uid=True
    )
    return PrepareTestPaths(tape_file, no_prepare_dir, missing_dir)


@pytest.fixture(scope="class")
def evict_files(
    eos_client: EosClientHost, cta_cli: CtaCliHost, disk_instance_name: str, test_dir: Path
) -> dict[bool, Path]:
    # Give each eviction case its own replica, but share the archive and recall mounts.
    cta_cli.set_all_drives_up()
    files = {
        include_missing: eos_client.generate_and_archive_file(
            disk_instance_name, test_dir / "prepare_evict", append_uid=True, wait=False
        )
        for include_missing in (False, True)
    }
    for path in files.values():
        eos_client.wait_for_file_archival(disk_instance_name, path)
        eos_client.wait_for_file_eviction(disk_instance_name, path)
    eos_client.retrieve_files(disk_instance_name, list(files.values()))
    return files


# =========================================================================
#  Tests
# =========================================================================


###
# TPC capabilities
#
# if the installed xrootd version is not the same as the one used to compile eos
# Third Party Copy can be broken
#
# Valid check:
# [ ~]# xrdfs
# root://pps-ngtztag6p5ht-minion-2.cern.ch:1101 query config tpc
# 1
#
# invalid check:
# [ ~]# xrdfs root://ctaeos.toto.svc.cluster.local:1095 query config tpc
# tpc
def test_eos_xrootd_third_party_copy_capabilities(eos_mgm: EosMgmHost, disk_instance_name: str) -> None:
    """Verifies that all online EOS FST nodes have xrootd TPC capabilities enabled."""
    del disk_instance_name  # This fixture ensures that a disk instance is available.

    # Fetch nodes
    node_ls_raw = eos_mgm.exec_with_output("eos -j root://localhost node ls")
    node_envelope = json.loads(node_ls_raw)
    node_data = node_envelope.get("result", [])

    # Filter for online nodes and extract their hostport addresses
    online_hostports = [node["hostport"] for node in node_data if node.get("status") == "online" and "hostport" in node]

    assert online_hostports, "No online FST nodes were found to test!"

    failed_nodes = []
    print(f"Checking xrootd TPC capabilities on {len(online_hostports)} online FSTs...")

    for hostport in online_hostports:
        # Querying the node config for tpc capability (returns '1' if enabled)
        tpc_query_cmd = f"xrdfs root://{hostport} query config tpc"

        result = eos_mgm.exec_with_output(tpc_query_cmd, throw_on_failure=False)
        if "1" in result:
            print(f"{hostport}: OK")
        else:
            print(f"{hostport}: KO (Result: {result.strip()})")
            failed_nodes.append(hostport)

    assert not failed_nodes, f"TPC capabilities validation FAILED for the following nodes: {failed_nodes}"


def test_eos_xrootd_api_fts_compliance(eos_mgm: EosMgmHost) -> None:
    """Verifies that xrdfs query prepare preserves the exact requested sequence order and duplicates.

    Write 3 files and xrdfs query them in reverse order with duplicates.
    `xrdfs query prepare 3 2 1 3` must answer 3 2 1 3.
    """
    tmp_dir = eos_mgm.base_dir_path / f"tmp_xrd_fts_compliance_{str(uuid.uuid4())[:8]}"

    eos_mgm.exec(f"eos mkdir -p {tmp_dir}")
    eos_mgm.exec(f"eos chmod 777 {tmp_dir}")

    # Define the exact tracking order payload (including intentional duplicate sequence)
    file_sequence = ["3", "2", "1", "3"]
    input_paths = [f"{tmp_dir}/{name}" for name in file_sequence]

    unique_paths = set(input_paths)
    for path in unique_paths:
        eos_mgm.exec(f"eos touch {path}")

    # Request prepare configuration via xrdfs in the original sequence layout
    paths_payload = " ".join(input_paths)
    print(f"Checking xrootd API FTS compliance querying: {paths_payload}")

    # xrdfs query prepare 0 <paths...> returns JSON detailing the responses arrays
    query_output = eos_mgm.exec_with_output(f"xrdfs root://localhost query prepare 0 {paths_payload}")

    response_data = json.loads(query_output)
    # Safely extract paths from the JSON response items mapping
    output_paths = [item["path"] for item in response_data.get("responses", [])]

    # Both the order and elements must match exactly
    assert input_paths == output_paths, (
        "FTS Compliance Failed! The xrdfs query prepare did not maintain the original request sequence."
    )

    print("xrootd_API capabilities: SUCCESS")

    eos_mgm.force_remove_directory(tmp_dir)


def test_simple_archive_retrieve(
    eos_client: EosClientHost,
    cta_cli: CtaCliHost,
    test_dir: Path,
    disk_instance_name: str,
) -> None:
    # Archive a fresh file and inspect its initial tape-backed state
    cta_cli.set_all_drives_up()
    file_path = test_dir / "test_simple_archive_retrieve"
    file_path = eos_client.generate_and_archive_file(
        disk_instance_name, destination_path=file_path, wait=True, append_uid=True
    )
    print("Information about the archived testing file:")
    print(eos_client.file_info(disk_instance_name, file_path))

    # Recall the file to disk, then evict its disk replica again.
    eos_client.retrieve_file(disk_instance_name, file_path, wait=True)
    print("Information about the retrieved testing file:")
    print(eos_client.file_info(disk_instance_name, file_path))

    # The original test attempts to evict as poweruser1, but this does not work
    eos_client.evict_file(disk_instance_name, file_path, user="eosadmin1", wait=True)
    print("Information about the evicted testing file:")
    print(eos_client.file_info(disk_instance_name, file_path))

    # Remove the namespace entry once the full lifecycle has been exercised
    eos_client.delete_file(disk_instance_name, file_path)


def test_multiple_checksums_are_stored_in_cta(
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    cta_cli: CtaCliHost,
    cta_storage_class: str,
    disk_instance_name: str,
    test_dir: Path,
) -> None:
    minimum_eos_version = Version("5.5.2")
    if eos_mgm.eos_version < minimum_eos_version:
        pytest.skip(f"This test requires EOS >= {minimum_eos_version}, got {eos_mgm.eos_version}")

    cta_cli.set_all_drives_up()

    checksum_dir = test_dir / "multiple_checksums"
    eos_mgm.exec("eos space config default space.altxs=on")
    eos_mgm.exec(f"eos mkdir -p '{checksum_dir}'")
    eos_mgm.exec(f"eos attr set sys.archive.storage_class='{cta_storage_class}' '{checksum_dir}'")
    eos_mgm.exec(f"eos attr set sys.altxs='crc32,crc32c,md5,sha1,crc64,sha256,xxhash64,blake3,hwh64' '{checksum_dir}'")

    file_path = eos_client.generate_and_archive_file(
        disk_instance_name,
        destination_path=checksum_dir / "test_multiple_checksums",
        wait=True,
        append_uid=True,
    )

    eos_file = json.loads(eos_client.file_info(disk_instance_name, file_path, json_output=True))
    eos_checksums = {
        eos_file["checksumtype"]: eos_file["checksumvalue"],
        **{checksum["type"]: checksum["value"] for checksum in eos_file["altchecksums"]},
    }

    checksum_type_names = {"adler": "ADLER32", "sha": "SHA1"}

    # EOS checksum values may have leading spaces, replace them with zeroes before comparing with CTA.
    expected_checksums = {
        checksum_type_names.get(checksum_type, checksum_type.upper()): value.strip().zfill(len(value))
        for checksum_type, value in eos_checksums.items()
    }

    expected_types = {
        "ADLER32",
        "CRC32",
        "CRC32C",
        "MD5",
        "SHA1",
        "CRC64",
        "SHA256",
        "XXHASH64",
        "BLAKE3",
        "HWH64",
    }
    assert expected_checksums.keys() == expected_types

    archive_id = eos_file["xattr"]["sys.archive.file_id"]
    tape_files = json.loads(cta_cli.exec_with_output(f"cta-admin --json tf ls --id '{archive_id}'"))
    assert len(tape_files) == 1

    cta_checksums = {checksum["type"]: checksum["value"] for checksum in tape_files[0]["af"]["checksum"]}
    assert cta_checksums == expected_checksums


def test_archive(
    eos_client: EosClientHost,
    disk_instance_name: str,
    client_params: ClientParams,
    archive_directory: Path,
) -> None:
    eos_client.generate_and_archive_files(
        disk_instance_name,
        archive_directory,
        file_count=client_params.file_count,
        file_size_kb=client_params.file_size_kb,
        parallelism=client_params.process_count,
    )


def test_retrieve(
    eos_client: EosClientHost,
    disk_instance_name: str,
    client_params: ClientParams,
    archive_directory: Path,
) -> None:
    started = time.monotonic()
    print(
        f"Retrieving {client_params.file_count} files from {disk_instance_name}:{archive_directory} as poweruser1; "
        f"activity=T0Reprocess, workers={client_params.process_count}, "
        f"timeout={40 + client_params.file_count // 5}s",
        flush=True,
    )
    # Recall the complete archive batch using the same activity as the former script.
    requests = eos_client.retrieve_directory(
        disk_instance_name,
        archive_directory,
        activity="T0Reprocess",
        parallelism=client_params.process_count,
        wait_timeout_secs=40 + client_params.file_count // 5,
    )
    print(f"Retrieve request IDs and paths are recorded in {requests.remote_manifest}")
    assert len(requests) == client_params.file_count, "Not all archived files were submitted for retrieval"
    print(
        f"Retrieve complete: {len(requests)}/{client_params.file_count} files on disk "
        f"in {time.monotonic() - started:.1f}s"
    )


def test_evict(
    eos_client: EosClientHost,
    client_params: ClientParams,
    disk_instance_name: str,
    archive_directory: Path,
) -> None:
    started = time.monotonic()
    print(
        f"Evicting {client_params.file_count} files from {disk_instance_name}:{archive_directory} as poweruser1 "
        "using PREPARE -e, batches of 40, and 10 workers",
        flush=True,
    )
    # Exercise user PREPARE eviction, retaining the original batches of 40 and ten workers.
    # Generate the known paths remotely to avoid one Kubernetes exec connection per batch.
    prefix = shlex.quote(str(archive_directory / "0" / "file_"))
    worker = (
        "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 "
        f'xrdfs {shlex.quote(disk_instance_name)} prepare -e "$@"'
    )
    eos_client.exec(
        f"set -o pipefail; seq 0 {client_params.file_count - 1} | "
        f"awk -v prefix={prefix} '{{print prefix $0}}' | "
        f"xargs -d '\n' -r -n 40 -P 10 sh -c {shlex.quote(worker)} _"
    )

    print("All eviction requests submitted; waiting up to 20s for disk deletions to finish", flush=True)
    eos_client.wait_for_directory_eviction(disk_instance_name, archive_directory)
    total, remaining = eos_client.file_eviction_counts(disk_instance_name, archive_directory)
    assert total == client_params.file_count, "File count changed during eviction"
    assert remaining == 0, "Some retrieved files are not fully evicted"
    print(
        f"Eviction complete: {total}/{client_params.file_count} files on tape only in {time.monotonic() - started:.1f}s"
    )


def test_abort_prepare(
    eos_client: EosClientHost,
    cta_cli: CtaCliHost,
    client_params: ClientParams,
    disk_instance_name: str,
    archive_directory: Path,
) -> None:
    print(f"Testing PREPARE cancellation for {disk_instance_name}:{archive_directory}; stopping drives", flush=True)
    # Reuse the batch archived and evicted by the preceding tests.
    # Set all drives down to ensure requests stay in the queue and can be aborted
    cta_cli.wait_for_drives_to_stop_transferring()
    cta_cli.set_all_drives_down()

    # Submit retrieve requests
    requests = eos_client.retrieve_directory(
        disk_instance_name,
        archive_directory,
        wait=False,
        activity="T0Reprocess",
        parallelism=client_params.process_count,
    )
    assert requests, f"No archived files found below {archive_directory}"

    print(f"Submitted {len(requests)} requests; manifest: {requests.remote_manifest}; queue timeout: 20s", flush=True)
    # Wait for them to queue
    deadline = time.monotonic() + 20
    while cta_cli.retrieve_queue_file_count() != len(requests) and time.monotonic() < deadline:
        time.sleep(1)
    assert cta_cli.retrieve_queue_file_count() == len(requests), "Not all retrieve requests were queued"

    print(f"All {len(requests)} requests queued; aborting with {client_params.process_count} workers", flush=True)
    # Abort every queued PREPARE request
    eos_client.abort_files(disk_instance_name, requests, parallelism=client_params.process_count)

    # CTA clears the cancelled requests when the retrieve queues are processed. Do not wait for UP here because the
    # drives can immediately transition to TRANSFERING while consuming the queues.
    cta_cli.set_all_drives_up(wait=False)
    cta_cli.wait_for_queue_to_empty(wait_timeout_secs=20)

    # Check the entire directory in one query, including the expected file count.
    total, remaining = eos_client.file_eviction_counts(disk_instance_name, archive_directory)
    assert total == len(requests), "File count changed after cancellation"
    assert remaining == 0, "Some files are not fully evicted after cancellation"
    print(f"Cancellation complete: queue drained and {total}/{len(requests)} files remain on tape only")


def test_multiple_retrieve(
    cta_cli: CtaCliHost, eos_client: EosClientHost, disk_instance_name: str, test_dir: Path
) -> None:
    cta_cli.set_all_drives_up()
    paths = [test_dir / f"multiple_retrieve_{index}" for index in range(4)]
    print(f"Testing shared recall for {len(paths)} files on {disk_instance_name}: {paths}", flush=True)

    def assert_counter(expected: int) -> None:
        for path in paths:
            # Exercise the XRootD attribute interface as well as the counter semantics.
            output = eos_client.exec_with_output(
                "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 "
                f"xrdfs {shlex.quote(disk_instance_name)} xattr {shlex.quote(str(path))} "
                "get sys.retrieve.evict_counter"
            )
            match = re.search(r"(?m)^\s*sys\.retrieve\.evict_counter=[\"']?(\d+)[\"']?\s*$", output)
            assert match is not None, f"{path}: invalid XRootD eviction counter response: {output!r}"
            counter = int(match[1])
            print(f"{path}: eviction counter={counter}, expected={expected}", flush=True)
            assert counter == expected, f"{path}: expected eviction counter {expected}, got {counter}"

    # Create independent files and ensure retrieval starts with tape-only replicas.
    for path in paths:
        eos_client.archive_file(disk_instance_name, path, Path("/etc/group"), wait=False)
    for path in paths:
        eos_client.wait_for_file_archival(disk_instance_name, path, wait_timeout_secs=90)
    eos_client.wait_for_files_eviction(disk_instance_name, paths, wait_timeout_secs=90)

    print("Files archived and evicted; stopping drives to queue two staging requests per file", flush=True)
    # Keep both initial requests pending so this exercises shared recall, not two on-disk requests.
    cta_cli.wait_for_drives_to_stop_transferring()
    try:
        cta_cli.set_all_drives_down()
        for request_number in range(1, 3):
            result = eos_client.prepare_files(disk_instance_name, paths)
            assert result.success, result.stderr
            print(f"Queued stage request {request_number}/2: {result.stdout.strip()}", flush=True)
    finally:
        print("Restoring drives so the shared recall can complete (timeout: 90s per file)", flush=True)
        cta_cli.set_all_drives_up(wait=False)
    eos_client.wait_for_files_retrieval(disk_instance_name, paths, wait_timeout_secs=90)
    assert_counter(2)

    print("All files recalled; submitting two additional staging requests while files are on disk", flush=True)
    # Further requests for files already on disk must increment the same counter.
    for request_number in range(1, 3):
        result = eos_client.prepare_files(disk_instance_name, paths)
        assert result.success, result.stderr
        print(f"On-disk stage request {request_number}/2: {result.stdout.strip()}", flush=True)

    # Each PREPARE eviction releases one user; only the last may remove the disk replicas.
    for expected_counter in range(4, 0, -1):
        assert_counter(expected_counter)
        for path in paths:
            assert eos_client.is_file_on_disk(disk_instance_name, path), f"{path} was evicted prematurely"
            assert eos_client.is_file_on_tape(disk_instance_name, path), f"{path} lost its tape replica"
        print(
            f"All replicas still on disk; evicting to reduce counters {expected_counter} -> {expected_counter - 1}",
            flush=True,
        )
        result = eos_client.evict_prepare(disk_instance_name, paths)
        assert result.success, result.stderr

    eos_client.wait_for_files_eviction(disk_instance_name, paths, wait_timeout_secs=90)
    print(f"Final eviction complete; deleting {len(paths)} test files", flush=True)
    eos_client.delete_files(disk_instance_name, paths)

    print("Multiple-retrieve checks and cleanup complete")


class TestPrepare:
    """Verify that PREPARE handles every path independently and idempotently.

    A failing path must not affect valid paths in the same stage request, although stage returns an error when every
    path fails. Query responses must identify failed paths through error_text. Abort and evict operate on every path but
    return an error if any individual path fails.
    """

    def test_prepare_existing_file(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        prepare_test_paths: PrepareTestPaths,
    ) -> None:
        # Keep the request in the queue so its query response can be inspected deterministically
        cta_cli.set_all_drives_down()
        result = eos_client.prepare_files(disk_instance_name, [prepare_test_paths.tape_file])
        assert result.success, result.stderr
        request_id = result.stdout.strip()

        try:
            # A valid tape file must be represented as an active request without an error
            response = prepare_response_for_path(
                eos_client.query_prepare(disk_instance_name, request_id, [prepare_test_paths.tape_file]),
                prepare_test_paths.tape_file,
            )
            assert response == {
                **response,
                "path_exists": True,
                "requested": True,
                "has_reqid": True,
                "error_text": "",
            }
        finally:
            abort = eos_client.abort_prepare(disk_instance_name, request_id, [prepare_test_paths.tape_file])
            assert abort.success, abort.stderr

    def test_prepare_missing_file_fails(
        self, eos_client: EosClientHost, disk_instance_name: str, prepare_test_paths: PrepareTestPaths
    ) -> None:
        # A request containing only a nonexistent path must fail immediately
        missing_file = prepare_test_paths.missing_dir / str(uuid.uuid4())
        print("The following PREPARE request is expected to fail because the file does not exist")
        result = eos_client.prepare_files(disk_instance_name, [missing_file])
        assert not result.success

    @pytest.mark.parametrize("all_forbidden", [False, True], ids=["one-of-two", "all"])
    def test_prepare_without_permission(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        prepare_test_paths: PrepareTestPaths,
        all_forbidden: bool,
    ) -> None:
        # Create files whose ACL permits access but explicitly denies PREPARE requests
        if not all_forbidden:
            cta_cli.set_all_drives_down()
        forbidden_files = [
            prepare_test_paths.no_prepare_dir / str(uuid.uuid4()) for _ in range(2 if all_forbidden else 1)
        ]
        for path in forbidden_files:
            eos_client.exec(f"KRB5CCNAME=/tmp/user1/krb5cc_0 xrdcp /etc/group root://{disk_instance_name}/{path}")
        # A mixed request succeeds overall, while a request with no valid path fails
        paths = forbidden_files if all_forbidden else [prepare_test_paths.tape_file, forbidden_files[0]]
        if all_forbidden:
            print("The following PREPARE request is expected to fail because every path is forbidden")
        result = eos_client.prepare_files(disk_instance_name, paths)
        assert result.success is not all_forbidden
        # Query the mixed request to ensure the forbidden path did not affect the valid one
        if not all_forbidden:
            request_id = result.stdout.strip()

            try:
                response = eos_client.query_prepare(disk_instance_name, request_id, paths)
                failed = prepare_response_for_path(response, forbidden_files[0])
                valid = prepare_response_for_path(response, prepare_test_paths.tape_file)
                assert failed["path_exists"] is True
                assert failed["requested"] is False
                assert failed["has_reqid"] is False
                assert failed["error_text"]
                assert valid["error_text"] == ""
            finally:
                abort = eos_client.abort_prepare(disk_instance_name, request_id, [prepare_test_paths.tape_file])
                assert abort.success, abort.stderr

    def test_prepare_with_valid_and_missing_file(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        prepare_test_paths: PrepareTestPaths,
    ) -> None:
        # Combine a valid tape file with a missing path and keep the valid request queued for inspection
        cta_cli.set_all_drives_down()
        missing_file = prepare_test_paths.missing_dir / str(uuid.uuid4())
        paths = [prepare_test_paths.tape_file, missing_file]
        result = eos_client.prepare_files(disk_instance_name, paths)
        assert result.success
        request_id = result.stdout.strip()

        try:
            # The missing path reports its own failure without affecting the valid path
            response = eos_client.query_prepare(disk_instance_name, request_id, paths)
            failed = prepare_response_for_path(response, missing_file)
            valid = prepare_response_for_path(response, prepare_test_paths.tape_file)
            assert failed["path_exists"] is False
            assert failed["requested"] is False
            assert failed["has_reqid"] is False
            assert failed["error_text"]
            assert valid["error_text"] == ""
        finally:
            abort = eos_client.abort_prepare(disk_instance_name, request_id, [prepare_test_paths.tape_file])
            assert abort.success, abort.stderr

    def test_prepare_with_only_missing_files(
        self,
        eos_client: EosClientHost,
        disk_instance_name: str,
        prepare_test_paths: PrepareTestPaths,
    ) -> None:
        # A PREPARE request containing no valid paths must fail outright
        missing_files = [prepare_test_paths.missing_dir / str(uuid.uuid4()) for _ in range(2)]
        print("The following PREPARE request is expected to fail because every file is missing")
        result = eos_client.prepare_files(disk_instance_name, missing_files)
        assert not result.success

    def test_prepare_multiple_file_response(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        prepare_test_paths: PrepareTestPaths,
    ) -> None:
        # Create enough tape, forbidden, and missing files to exercise a heterogeneous response
        tape_files = [prepare_test_paths.tape_file]
        cta_cli.set_all_drives_up()
        tape_files.extend(
            [
                eos_client.generate_and_archive_file(
                    disk_instance_name,
                    prepare_test_paths.tape_file.parent / "prepare_multi",
                    append_uid=True,
                    wait=False,
                )
                for _ in range(3)
            ]
        )
        # Submit all copies before waiting so the files can share archive sessions.
        for path in tape_files[1:]:
            eos_client.wait_for_file_archival(disk_instance_name, path, wait_timeout_secs=90)
            eos_client.wait_for_file_eviction(disk_instance_name, path, wait_timeout_secs=90)
        cta_cli.set_all_drives_down()
        forbidden_files = [prepare_test_paths.no_prepare_dir / str(uuid.uuid4()) for _ in range(4)]
        missing_files = [prepare_test_paths.missing_dir / str(uuid.uuid4()) for _ in range(4)]
        for path in forbidden_files:
            eos_client.exec(f"KRB5CCNAME=/tmp/user1/krb5cc_0 xrdcp /etc/group root://{disk_instance_name}/{path}")
        paths = tape_files + forbidden_files + missing_files
        # Submit all path categories together and validate every response entry
        result = eos_client.prepare_files(disk_instance_name, paths)
        assert result.success
        request_id = result.stdout.strip()
        assert request_id
        assert not request_id.isspace()

        try:
            response = eos_client.query_prepare(disk_instance_name, request_id, paths)
            assert len(response["responses"]) == len(paths)
            assert all(
                prepare_response_for_path(response, path)["path_exists"] for path in tape_files + forbidden_files
            )
            assert all(prepare_response_for_path(response, path)["error_text"] == "" for path in tape_files)
            assert all(
                prepare_response_for_path(response, path)["error_text"] for path in forbidden_files + missing_files
            )
            assert all(not prepare_response_for_path(response, path)["path_exists"] for path in missing_files)
        finally:
            # Do not leave valid recalls queued for the next test when the drives are brought back up.
            abort = eos_client.abort_prepare(disk_instance_name, request_id, tape_files)
            assert abort.success, abort.stderr

    @pytest.mark.parametrize("include_missing", [False, True], ids=["success", "partial-failure"])
    def test_prepare_abort(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        prepare_test_paths: PrepareTestPaths,
        include_missing: bool,
    ) -> None:
        # Queue a valid PREPARE request, optionally aborting it alongside a missing path
        cta_cli.set_all_drives_down()
        prepare = eos_client.prepare_files(disk_instance_name, [prepare_test_paths.tape_file])
        assert prepare.success
        paths = [prepare_test_paths.tape_file]
        if include_missing:
            paths.append(prepare_test_paths.missing_dir / str(uuid.uuid4()))
            print("The following PREPARE abort is expected to fail for the missing path")
        abort = eos_client.abort_prepare(
            disk_instance_name,
            prepare.stdout.strip(),
            paths,
        )
        assert abort.success is not include_missing
        # The valid path must be cancelled even when another path makes the command fail
        response = prepare_response_for_path(
            eos_client.query_prepare(disk_instance_name, prepare.stdout.strip(), [prepare_test_paths.tape_file]),
            prepare_test_paths.tape_file,
        )
        assert response["path_exists"] is True
        assert response["requested"] is False
        assert response["has_reqid"] is False
        assert response["error_text"] == ""

    @pytest.mark.parametrize("include_missing", [False, True], ids=["success", "partial-failure"])
    def test_prepare_evict(
        self,
        eos_client: EosClientHost,
        disk_instance_name: str,
        test_dir: Path,
        evict_files: dict[bool, Path],
        include_missing: bool,
    ) -> None:
        file_path = evict_files[include_missing]
        paths = [file_path]
        if include_missing:
            paths.append(test_dir / "none" / str(uuid.uuid4()))
            print("The following PREPARE eviction is expected to fail for the missing path")
        # A missing companion path changes the command status but must not block the valid eviction
        result = eos_client.evict_prepare(disk_instance_name, paths)
        assert result.success is not include_missing
        eos_client.wait_for_file_eviction(disk_instance_name, file_path)


def test_delete_on_closew_error(eos_client: EosClientHost, disk_instance_name: str, test_dir: Path) -> None:
    # An archival failure before the archive request is queued triggers delete-on-close. EOS must remove every replica
    # and the namespace entry without ever queueing an archive request.
    test_directory = test_dir / "fail_on_closew_test"
    test_file = test_directory / str(uuid.uuid4())
    eos_admin = f"KRB5CCNAME=/tmp/eosadmin1/krb5cc_0 eos -r 0 0 root://{disk_instance_name}"

    # Configure a storage class that makes the CLOSEW workflow fail before CTA queues an archive request
    print("The following cleanup command may fail because the test directory is normally absent")
    eos_client.exec(f"{eos_admin} rm -rf '{test_directory}'", throw_on_failure=False)
    eos_client.exec(f"{eos_admin} mkdir '{test_directory}'")
    try:
        eos_client.exec(f"{eos_admin} attr set sys.archive.storage_class=fail_on_closew_test '{test_directory}'")

        # Writing the file must fail and trigger EOS's delete-on-close handling
        print("The following archive is expected to fail and trigger delete-on-close handling")
        copy_result = eos_client.exec(
            f"KRB5CCNAME=/tmp/user1/krb5cc_0 xrdcp /etc/group root://{disk_instance_name}/{test_file}",
            capture_output=True,
            throw_on_failure=False,
        )
        assert not copy_result.success, "xrdcp succeeded despite the CLOSEW workflow error"

        # Exit status 2 specifically means that EOS removed the namespace entry; other failures must not pass the test
        file_info_status = eos_client.exec_with_output(
            f"eos root://{disk_instance_name} fileinfo '{test_file}' >/dev/null 2>&1; printf '%s' $?"
        )
        assert file_info_status == "2", (
            f"Expected EOS fileinfo to report a missing namespace entry (exit 2), got {file_info_status}"
        )
    finally:
        # Keep reruns independent even when an assertion above fails
        eos_client.exec(f"{eos_admin} rm -rf '{test_directory}'", throw_on_failure=False)


def test_delete_on_closew_without_adler32(
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    disk_instance_name: str,
    test_dir: Path,
) -> None:
    # Reject a file without ADLER32 during CLOSEW
    # EOS removes that file through delete-on-close
    test_directory = test_dir / "closew_without_adler32"
    test_file = test_directory / str(uuid.uuid4())

    eos_mgm.force_remove_directory(test_directory)
    eos_mgm.exec(f"eos mkdir -p '{test_directory}'")

    try:
        # Make EOS calculate MD5 instead of the ADLER32 required by CTA.
        eos_mgm.exec(f"eos attr set sys.forced.checksum=md5 '{test_directory}'")

        copy_result = eos_client.exec(
            f"KRB5CCNAME=/tmp/user1/krb5cc_0 xrdcp /etc/group root://{disk_instance_name}/{test_file}",
            capture_output=True,
            throw_on_failure=False,
        )
        assert not copy_result.success, "xrdcp succeeded without an ADLER32 checksum"

        file_info_status = eos_client.exec_with_output(
            f"eos root://{disk_instance_name} fileinfo '{test_file}' >/dev/null 2>&1; printf '%s' $?"
        )
        assert file_info_status == "2", (
            f"Expected EOS to remove the file after CLOSEW rejection, got fileinfo exit status {file_info_status}"
        )
    finally:
        eos_mgm.force_remove_directory(test_directory)


def test_archive_zero_length_file(eos_client: EosClientHost, disk_instance_name: str, test_dir: Path) -> None:
    # Create an empty source and attempt to archive it
    source_path = Path(f"/tmp/empty_file_{uuid.uuid4().hex}")
    destination_path = test_dir / source_path.name
    eos_client.exec(f"truncate -s 0 '{source_path}'")
    print("The following archive is expected to fail because zero-length files are forbidden")
    result = eos_client.exec(
        f"KRB5CCNAME=/tmp/user1/krb5cc_0 xrdcp '{source_path}' root://{disk_instance_name}/{destination_path}",
        capture_output=True,
        throw_on_failure=False,
    )
    # Verify both that the copy failed and that it reached the expected zero-length validation
    assert not result.success, "Archiving a zero-length file unexpectedly succeeded"
    error_output = result.stdout + result.stderr
    assert "0-length" in error_output.lower(), f"Unexpected xrdcp error: {error_output}"


class TestEosEvict:
    def test_eos_evict_counter_and_missing_tape_copy(
        self, eos_client: EosClientHost, cta_cli: CtaCliHost, disk_instance_name: str, test_dir: Path
    ) -> None:
        # Put the destination tape drives down so no tape copy can be written
        file_path = test_dir / f"eos_evict_{uuid.uuid4().hex}"
        cta_cli.set_all_drives_down()

        # Write a file for archival and discover the FSID of its disk replica
        eos_client.archive_file(disk_instance_name, file_path, Path("/etc/group"), wait=False)
        file_info = json.loads(
            eos_client.exec_with_output(
                "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 "
                f"eos --json root://{disk_instance_name} info '{file_path}'"
            )
        )
        disk_fsid = next(
            location["fsid"] for location in file_info["locations"] if location["schedgroup"].startswith("default")
        )

        # A normal eviction must fail while no tape replica exists
        print("The following eviction is expected to fail because the file has no tape replica")
        result = eos_client.exec(
            "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 "
            f"eos root://{disk_instance_name} evict '{file_path}'",
            throw_on_failure=False,
        )
        assert not result.success

        # Selecting the disk FSID and bypassing the counter must still fail without a tape replica
        print("The following forced eviction is expected to fail because the file has no tape replica")
        result = eos_client.exec(
            "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 "
            f"eos root://{disk_instance_name} evict --ignore-evict-counter --fsid {disk_fsid} '{file_path}'",
            throw_on_failure=False,
        )
        assert not result.success

        # Failed eviction attempts must leave the disk replica intact
        assert eos_client.is_file_on_disk(disk_instance_name, file_path)

        # Allow archival to finish, then verify the disk copy is removed and the tape copy exists
        cta_cli.set_all_drives_up(wait=False)
        eos_client.wait_for_file_archival(disk_instance_name, file_path)
        eos_client.wait_for_file_eviction(disk_instance_name, file_path)

        # Three retrieve requests should produce one disk replica with an eviction counter of three
        for _ in range(3):
            result = eos_client.prepare_files(disk_instance_name, [file_path])
            assert result.success
        eos_client.wait_for_file_retrieval(disk_instance_name, file_path)

        # Each normal evict decrements the counter and preserves the disk replica until it reaches zero
        for expected_counter in range(3, 0, -1):
            attributes = json.loads(
                eos_client.exec_with_output(
                    "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 "
                    f"eos --json root://{disk_instance_name} attr get sys.retrieve.evict_counter '{file_path}'"
                )
            )
            assert int(attributes["attr"]["get"][0]["sys"]["retrieve"]["evict_counter"]) == expected_counter
            eos_client.exec(
                "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 "
                f"eos root://{disk_instance_name} evict '{file_path}'"
            )

        # The disk replica is removed after the final counter reaches 0
        eos_client.wait_for_file_eviction(disk_instance_name, file_path)

    def test_eos_evict_explicit_fsid(
        self,
        cta_cli: CtaCliHost,
        eos_client: EosClientHost,
        disk_instance_name: str,
        test_dir: Path,
    ) -> None:
        cta_cli.set_all_drives_up()
        dummy_file_systems = [(101, "dummy_1"), (102, "dummy_2"), (103, "dummy_3")]
        missing_fsid = 200
        file_path = eos_client.generate_and_archive_file(
            disk_instance_name, test_dir / "eos_evict_fsid", append_uid=True
        )
        eos_admin = f"KRB5CCNAME=/tmp/eosadmin1/krb5cc_0 XrdSecPROTOCOL=krb5 eos -r 0 0 root://{disk_instance_name}"
        eos_power = "KRB5CCNAME=/tmp/poweruser1/krb5cc_0 XrdSecPROTOCOL=krb5 eos"

        try:
            # Add three dummy filesystems and advertise replicas on them in the namespace
            for fsid, name in dummy_file_systems:
                eos_client.exec(f"{eos_admin} space define '{name}'")
                eos_client.exec(f"{eos_admin} fs add -m {fsid} '{name}' localhost:1234 /does_not_exist_{fsid} '{name}'")
                eos_client.exec(f"{eos_admin} file tag '{file_path}' +{fsid}")

            def replica_count() -> int:
                info = json.loads(
                    eos_client.exec_with_output(f"{eos_power} --json root://{disk_instance_name} info '{file_path}'")
                )
                return len(info["locations"])

            # EOS should now advertise the tape replica and three dummy disk replicas
            assert replica_count() == 4

            # Eviction must reject the tape FSID, a nonexistent FSID, and incomplete option combinations
            failing_cases = [
                ("tape replica", f"--ignore-evict-counter --fsid {EOS_TAPE_FILESYSTEM_ID}"),
                ("nonexistent replica", f"--ignore-evict-counter --fsid {missing_fsid}"),
                ("counter not bypassed", "--fsid 101"),
                ("missing FSID", "--ignore-removal-on-fst"),
                ("counter not bypassed with removal ignored", "--ignore-removal-on-fst --fsid 101"),
            ]
            for case, options in failing_cases:
                print(f"The following eviction is expected to fail: {case}")
                result = eos_client.exec(
                    f"{eos_power} root://{disk_instance_name} evict {options} '{file_path}'", throw_on_failure=False
                )
                assert not result.success, f"Eviction unexpectedly succeeded for {case}"
            assert replica_count() == 4

            # Remove one selected replica while preserving all others
            eos_client.exec(
                f"{eos_power} root://{disk_instance_name} evict --ignore-evict-counter --fsid 101 '{file_path}'"
            )
            assert replica_count() == 3

            # Removing namespace metadata can succeed even if removal on the dummy FST is skipped
            eos_client.exec(
                f"{eos_power} root://{disk_instance_name} evict "
                f"--ignore-removal-on-fst --ignore-evict-counter --fsid 102 '{file_path}'"
            )
            assert replica_count() == 2

            # Remove all remaining disk replicas while preserving the tape replica.
            eos_client.exec(f"{eos_power} root://{disk_instance_name} evict --ignore-evict-counter '{file_path}'")
            assert replica_count() == 1
            assert eos_client.is_file_on_tape_only(disk_instance_name, file_path)
        finally:
            # Clean up
            for fsid, _ in dummy_file_systems:
                eos_client.exec(f"{eos_admin} fs config {fsid} configstatus=empty", throw_on_failure=False)
                eos_client.exec(f"{eos_admin} fs rm {fsid}", throw_on_failure=False)


def test_eos_immutable_file(
    eos_client: EosClientHost, disk_instance_name: str, test_dir: Path, remote_scripts_dir: Path
) -> None:
    script = Path("/tmp/xrootd_immutable_file.py")
    eos_client.copy_to(remote_scripts_dir / "eos_client" / script.name, script)
    file_url = f"root://{disk_instance_name}/{test_dir}/immutable_file_{uuid.uuid4().hex}"
    # Select the writer, leaving XRootD protocol negotiation enabled for the MGM-to-FST redirect.
    eos_client.exec(f"KRB5CCNAME=/tmp/user1/krb5cc_0 python3 {script} {shlex.quote(file_url)}")


def test_eos_timestamps_correctness(eos_client: EosClientHost, disk_instance_name: str, test_dir: Path) -> None:
    def persistent_timestamps(file_info: str) -> tuple[str, str]:
        timestamps = {}
        for name in ("Modify", "Birth"):
            match = re.search(rf"^\s*{name}:.*?Timestamp:\s*(.+)$", file_info, re.MULTILINE)
            assert match is not None, f"Could not find {name} timestamp in EOS file info:\n{file_info}"
            timestamps[name] = match.group(1).strip()
        return timestamps["Modify"], timestamps["Birth"]

    # Modify and birth timestamps must remain stable across tape operations. The change timestamp is allowed to change
    file_path = test_dir / f"test_eos_timestamps_{uuid.uuid4().hex}"
    eos_client.archive_file(disk_instance_name, file_path, Path("/etc/group"), wait=False)
    timestamps_before_archive = persistent_timestamps(eos_client.file_info(disk_instance_name, file_path))

    # Compare the persistent timestamps after archive, retrieve, and eviction transitions
    eos_client.wait_for_file_archival(disk_instance_name, file_path)
    assert persistent_timestamps(eos_client.file_info(disk_instance_name, file_path)) == timestamps_before_archive

    eos_client.wait_for_file_eviction(disk_instance_name, file_path)
    eos_client.retrieve_file(disk_instance_name, file_path)
    assert persistent_timestamps(eos_client.file_info(disk_instance_name, file_path)) == timestamps_before_archive

    eos_client.evict_file(disk_instance_name, file_path)
    assert persistent_timestamps(eos_client.file_info(disk_instance_name, file_path)) == timestamps_before_archive
