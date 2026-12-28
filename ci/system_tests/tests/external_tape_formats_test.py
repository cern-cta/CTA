# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import shlex
import time
import uuid
from pathlib import Path

import pytest

from system_tests.helpers.hosts import CtaRmcdHost, CtaTapedHost

ENSTORE_LABEL_BLOCK_SIZE = 80
OSM_HEADER_BLOCK_SIZE = 32768
TAPE_PAYLOAD_BLOCK_SIZE = 262144

OSM_HEADER_BLOCK_COUNT = 2
OSM_FILE_BLOCK_COUNT = 202

ENSTORE_TAPE_SLOT = 2
ENSTORE_LARGE_TAPE_SLOT = 3
GNUTAR_TAPE_SLOT = 4

# gnutar/A01001: two archives written with "tar -b 8192" (4 MiB records), one file each, no tar volume header
GNUTAR_VID = "A01001"
GNUTAR_RECORD_SIZE = 4194304
# (fseq, block ID, tar file in the dump, tar member, size in bytes, adler32)
GNUTAR_TAPE_FILES = [
    (1, 0, "fseq1.tar", "testfile1.dat", 1000000, "2ce70aa3"),
    (2, 2, "fseq2.tar", "testfile2.dat", 2000000, "b8acc58f"),
]

# =========================================================================
#  Helpers
# =========================================================================


@pytest.fixture(scope="module")
def external_tape_formats_path(cta_rmcd: CtaRmcdHost) -> Path:
    external_tape_formats_path = Path("/tmp") / "external-tape-formats"

    # Note that the cleanup of the system tests will restart all pods and therefore wipe this directory again between
    # runs so we don't bother cleaning it up manually
    cta_rmcd.exec("sudo microdnf install -y git git-lfs")
    cta_rmcd.exec("git lfs install --skip-repo")
    cta_rmcd.exec(f"git clone https://gitlab.cern.ch/cta/ci/external-tape-formats {external_tape_formats_path}")
    # TODO: remove this once the GNU tar dump (branch add-gnutar-tape) is merged into external-tape-formats main.
    # The branch is based on main, so it also contains the OSM and Enstore dumps.
    cta_rmcd.exec(f"cd {external_tape_formats_path} && git checkout add-gnutar-tape")

    return external_tape_formats_path


def wait_for_device_ready(host: CtaRmcdHost, drive_device: str, timeout_seconds: int = 60) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_result = None

    while time.monotonic() < deadline:
        last_result = host.exec(f"mt -f {drive_device} status", capture_output=True, throw_on_failure=False)
        if last_result.success:
            return
        time.sleep(1)

    stderr = last_result.stderr.strip() if last_result else ""
    raise TimeoutError(f"Tape device {drive_device} still busy after {timeout_seconds}s. {stderr}")


def wait_for_drive_readable(cta_taped: CtaTapedHost, drive_device: str, timeout_seconds: int = 30) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_result = None

    while time.monotonic() < deadline:
        rewind_result = cta_taped.exec(f"mt -f {drive_device} rewind", capture_output=True, throw_on_failure=False)
        read_result = cta_taped.exec(
            f"dd if={drive_device} of=/dev/null bs={TAPE_PAYLOAD_BLOCK_SIZE} count=1",
            capture_output=True,
            throw_on_failure=False,
        )
        final_rewind_result = cta_taped.exec(
            f"mt -f {drive_device} rewind",
            capture_output=True,
            throw_on_failure=False,
        )
        last_result = read_result

        if rewind_result.success and read_result.success and final_rewind_result.success:
            return
        time.sleep(1)

    stderr = last_result.stderr.strip() if last_result else ""
    raise TimeoutError(f"Tape device {drive_device} still not readable after {timeout_seconds}s. {stderr}")


def write_tape_file(
    cta_rmcd: CtaRmcdHost, drive_device: str, input_path: str, block_size: int, description: str
) -> None:
    wait_for_device_ready(cta_rmcd, drive_device)

    last_result = None
    for attempt in range(1, 6):
        last_result = cta_rmcd.exec(
            f"dd if={input_path} of={drive_device} bs={block_size}",
            throw_on_failure=False,
        )
        if last_result.success:
            time.sleep(2)
            wait_for_device_ready(cta_rmcd, drive_device)
            return

        print(f"Failed to write {description} to {drive_device} (attempt {attempt}/5), waiting for mhvtl to settle")
        if last_result.stderr:
            print(last_result.stderr.rstrip())
        time.sleep(2)
        wait_for_device_ready(cta_rmcd, drive_device)

    stderr = last_result.stderr.strip() if last_result else ""
    raise RuntimeError(f"Failed to write {description} to {drive_device}. {stderr}")


def read_tape_file(
    cta_rmcd: CtaRmcdHost, drive_device: str, output_path: str, block_size: int, count: int, description: str
) -> None:
    wait_for_device_ready(cta_rmcd, drive_device)

    last_result = None
    for attempt in range(1, 6):
        last_result = cta_rmcd.exec(
            f"dd if={drive_device} of={output_path} bs={block_size} count={count}",
            throw_on_failure=False,
        )
        if last_result.success:
            return

        print(f"Failed to read {description} from {drive_device} (attempt {attempt}/5), waiting for mhvtl to settle")
        if last_result.stderr:
            print(last_result.stderr.rstrip())
        time.sleep(2)
        wait_for_device_ready(cta_rmcd, drive_device)

    stderr = last_result.stderr.strip() if last_result else ""
    raise RuntimeError(f"Failed to read {description} from {drive_device}. {stderr}")


def space_filemarks_forward(cta_rmcd: CtaRmcdHost, drive_device: str, count: int, description: str) -> None:
    wait_for_device_ready(cta_rmcd, drive_device)

    last_result = None
    for attempt in range(1, 6):
        last_result = cta_rmcd.exec(
            f"mt -f {drive_device} fsf {count}",
            capture_output=True,
            throw_on_failure=False,
        )
        if last_result.success:
            time.sleep(2)
            wait_for_device_ready(cta_rmcd, drive_device)
            return

        print(
            f"Failed to position to {description} on {drive_device} (attempt {attempt}/5), waiting for mhvtl to settle"
        )
        if last_result.stderr:
            print(last_result.stderr.rstrip())
        time.sleep(2)
        wait_for_device_ready(cta_rmcd, drive_device)

    stderr = last_result.stderr.strip() if last_result else ""
    raise RuntimeError(f"Failed to position to {description} on {drive_device}. {stderr}")


def remote_file_size(host: CtaRmcdHost, path: str) -> int:
    return int(host.exec_with_output(f"stat -c%s {path}"))


def remote_sha256(host: CtaRmcdHost, path: str) -> str:
    return host.exec_with_output(f"sha256sum {path}").split()[0]


def assert_remote_files_match(host: CtaRmcdHost, expected_path: str, actual_path: str) -> None:
    assert remote_file_size(host, actual_path) == remote_file_size(host, expected_path)
    assert remote_sha256(host, actual_path) == remote_sha256(host, expected_path)


def load_tape(cta_rmcd: CtaRmcdHost, slot: int, drive: int) -> None:
    library_device = shlex.quote(cta_rmcd.library_device)
    cta_rmcd.exec(f"mtx -f {library_device} status")
    cta_rmcd.exec(f"mtx -f {library_device} load {slot} {drive}")
    cta_rmcd.exec(f"mtx -f {library_device} status")


def unload_tape(cta_rmcd: CtaRmcdHost, slot: int, drive: int) -> None:
    library_device = shlex.quote(cta_rmcd.library_device)
    cta_rmcd.exec(f"mtx -f {library_device} status")
    cta_rmcd.exec(f"mtx -f {library_device} unload {slot} {drive}")
    cta_rmcd.exec(f"mtx -f {library_device} status")


def reload_tape(cta_rmcd: CtaRmcdHost, slot: int, drive: int) -> None:
    unload_tape(cta_rmcd, slot, drive)
    load_tape(cta_rmcd, slot, drive)
    time.sleep(2)


# =========================================================================
#  Tests
# =========================================================================


def test_load_tape(cta_rmcd: CtaRmcdHost) -> None:
    load_tape(cta_rmcd, 1, 0)


def test_read_osm_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost, external_tape_formats_path: Path) -> None:
    drive_device = cta_taped.drive_device
    osm_dir = external_tape_formats_path / "osm"

    # Get the device status where the tape is loaded and rewind it.
    cta_rmcd.exec(f"mt -f {drive_device} status")
    cta_rmcd.exec(f"mt -f {drive_device} rewind")

    # The header files have 4 more bytes in the git file
    cta_rmcd.exec(f"truncate -s -4 /{osm_dir}/L08033/L1")
    cta_rmcd.exec(f"touch /{osm_dir}/osm-tape.img")
    cta_rmcd.exec(f"dd if=/{osm_dir}/L08033/L1 of=/{osm_dir}/osm-tape.img bs={OSM_HEADER_BLOCK_SIZE}")
    cta_rmcd.exec(f"dd if=/{osm_dir}/L08033/L2 of=/{osm_dir}/osm-tape.img bs={OSM_HEADER_BLOCK_SIZE} seek=1")
    cta_rmcd.exec(
        f"dd if=/{osm_dir}/osm-tape.img of={drive_device} bs={OSM_HEADER_BLOCK_SIZE} count={OSM_HEADER_BLOCK_COUNT}"
    )
    cta_rmcd.exec(
        f"dd if=/{osm_dir}/L08033/file1 of={drive_device} bs={TAPE_PAYLOAD_BLOCK_SIZE} count={OSM_FILE_BLOCK_COUNT}"
    )
    cta_rmcd.exec(
        f"dd if=/{osm_dir}/L08033/file2 of={drive_device} bs={TAPE_PAYLOAD_BLOCK_SIZE} count={OSM_FILE_BLOCK_COUNT}"
    )
    cta_rmcd.exec(f"mt -f {drive_device} rewind")


def test_osm_reader(cta_taped: CtaTapedHost) -> None:
    print(f"Using drive: {cta_taped.drive_name}, device: {cta_taped.drive_device}")
    cta_taped.exec(f"sudo cta-test-osm-reader {cta_taped.drive_name} {cta_taped.drive_device}")


def test_unload_tape(cta_rmcd: CtaRmcdHost) -> None:
    unload_tape(cta_rmcd, 1, 0)


def test_load_enstore_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost) -> None:
    load_tape(cta_rmcd, ENSTORE_TAPE_SLOT, cta_taped.drive_index)


def test_read_write_enstore_tape(
    cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost, external_tape_formats_path: Path
) -> None:
    drive_device = cta_taped.drive_device
    layout_dir = f"{external_tape_formats_path}/enstore/FL1212_f1"
    readback_dir = f"/tmp/enstore_readback_{str(uuid.uuid4())[:8]}"

    cta_rmcd.exec(f"mkdir -p {readback_dir}")
    try:
        cta_rmcd.exec(f"test -f {layout_dir}/vol1_FL1212.bin")
        cta_rmcd.exec(f"test -f {layout_dir}/fseq1_payload.bin")

        cta_rmcd.exec(f"mt -f {drive_device} status")
        wait_for_device_ready(cta_rmcd, drive_device)
        cta_rmcd.exec(f"mt -f {drive_device} rewind")
        wait_for_device_ready(cta_rmcd, drive_device)

        write_tape_file(
            cta_rmcd,
            drive_device,
            f"{layout_dir}/vol1_FL1212.bin",
            ENSTORE_LABEL_BLOCK_SIZE,
            "Enstore VOL1 label",
        )
        write_tape_file(
            cta_rmcd,
            drive_device,
            f"{layout_dir}/fseq1_payload.bin",
            TAPE_PAYLOAD_BLOCK_SIZE,
            "Enstore payload",
        )

        cta_rmcd.exec(f"mt -f {drive_device} rewind")
        wait_for_device_ready(cta_rmcd, drive_device)
        read_tape_file(
            cta_rmcd,
            drive_device,
            f"{readback_dir}/vol1.bin",
            ENSTORE_LABEL_BLOCK_SIZE,
            1,
            "Enstore VOL1 label",
        )
        assert_remote_files_match(cta_rmcd, f"{layout_dir}/vol1_FL1212.bin", f"{readback_dir}/vol1.bin")

        cta_rmcd.exec(f"mt -f {drive_device} rewind")
        wait_for_device_ready(cta_rmcd, drive_device)
        space_filemarks_forward(cta_rmcd, drive_device, 1, "Enstore payload")

        payload_size = remote_file_size(cta_rmcd, f"{layout_dir}/fseq1_payload.bin")
        payload_blocks = (payload_size + TAPE_PAYLOAD_BLOCK_SIZE - 1) // TAPE_PAYLOAD_BLOCK_SIZE
        read_tape_file(
            cta_rmcd,
            drive_device,
            f"{readback_dir}/payload.bin",
            TAPE_PAYLOAD_BLOCK_SIZE,
            payload_blocks,
            "Enstore payload",
        )
        assert_remote_files_match(cta_rmcd, f"{layout_dir}/fseq1_payload.bin", f"{readback_dir}/payload.bin")

        cta_rmcd.exec(f"mt -f {drive_device} rewind")
        wait_for_device_ready(cta_rmcd, drive_device)
    finally:
        cta_rmcd.exec(f"rm -rf {readback_dir}")


def test_unload_enstore_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost) -> None:
    unload_tape(cta_rmcd, ENSTORE_TAPE_SLOT, cta_taped.drive_index)


def test_load_enstore_large_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost) -> None:
    load_tape(cta_rmcd, ENSTORE_LARGE_TAPE_SLOT, cta_taped.drive_index)


def test_write_enstore_large_tape(
    cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost, external_tape_formats_path: Path
) -> None:
    drive_device = cta_taped.drive_device
    layout_dir = f"{external_tape_formats_path}/enstorelarge/FL1587_f1"
    for segment in ["vol1_FL1587.bin", "fseq1_header.bin", "fseq1_payload.bin", "fseq1_trailer.bin"]:
        cta_rmcd.exec(f"test -f {layout_dir}/{segment}")

    cta_rmcd.exec(f"mt -f {drive_device} status")
    wait_for_device_ready(cta_rmcd, drive_device)
    cta_rmcd.exec(f"mt -f {drive_device} rewind")
    wait_for_device_ready(cta_rmcd, drive_device)

    write_tape_file(
        cta_rmcd,
        drive_device,
        f"{layout_dir}/vol1_FL1587.bin",
        ENSTORE_LABEL_BLOCK_SIZE,
        "EnstoreLarge VOL1 label",
    )
    write_tape_file(
        cta_rmcd,
        drive_device,
        f"{layout_dir}/fseq1_header.bin",
        TAPE_PAYLOAD_BLOCK_SIZE,
        "EnstoreLarge file header",
    )
    write_tape_file(
        cta_rmcd,
        drive_device,
        f"{layout_dir}/fseq1_payload.bin",
        TAPE_PAYLOAD_BLOCK_SIZE,
        "EnstoreLarge payload",
    )
    write_tape_file(
        cta_rmcd,
        drive_device,
        f"{layout_dir}/fseq1_trailer.bin",
        TAPE_PAYLOAD_BLOCK_SIZE,
        "EnstoreLarge trailer",
    )

    cta_rmcd.exec(f"mt -f {drive_device} rewind")
    time.sleep(2)
    wait_for_device_ready(cta_rmcd, drive_device)


def test_enstore_large_reader(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost) -> None:
    reload_tape(cta_rmcd, ENSTORE_LARGE_TAPE_SLOT, cta_taped.drive_index)
    wait_for_drive_readable(cta_taped, cta_taped.drive_device)

    print(f"Using drive: {cta_taped.drive_name}, device: {cta_taped.drive_device}")
    cta_taped.exec(f"sudo cta-test-enstore-large-reader {cta_taped.drive_name} {cta_taped.drive_device}")


def test_unload_enstore_large_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost) -> None:
    unload_tape(cta_rmcd, ENSTORE_LARGE_TAPE_SLOT, cta_taped.drive_index)


def test_load_gnutar_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost) -> None:
    load_tape(cta_rmcd, GNUTAR_TAPE_SLOT, cta_taped.drive_index)


def test_write_gnutar_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost, external_tape_formats_path: Path) -> None:
    drive_device = cta_taped.drive_device
    layout_dir = f"{external_tape_formats_path}/gnutar/{GNUTAR_VID}"
    for _, _, tar_file, _, _, _ in GNUTAR_TAPE_FILES:
        cta_rmcd.exec(f"test -f {layout_dir}/{tar_file}")

    cta_rmcd.exec(f"mt -f {drive_device} status")
    wait_for_device_ready(cta_rmcd, drive_device)
    cta_rmcd.exec(f"mt -f {drive_device} rewind")
    wait_for_device_ready(cta_rmcd, drive_device)

    # Each archive is one tape file: the st driver writes a file mark when dd closes the device
    for fseq, _, tar_file, _, _, _ in GNUTAR_TAPE_FILES:
        write_tape_file(
            cta_rmcd,
            drive_device,
            f"{layout_dir}/{tar_file}",
            GNUTAR_RECORD_SIZE,
            f"GNU tar archive fSeq {fseq}",
        )

    cta_rmcd.exec(f"mt -f {drive_device} rewind")
    time.sleep(2)
    wait_for_device_ready(cta_rmcd, drive_device)


@pytest.mark.parametrize("by_block_id", [False, True], ids=["by_fseq", "by_block_id"])
def test_gnutar_reader(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost, by_block_id: bool) -> None:
    reload_tape(cta_rmcd, GNUTAR_TAPE_SLOT, cta_taped.drive_index)
    wait_for_drive_readable(cta_taped, cta_taped.drive_device)

    print(f"Using drive: {cta_taped.drive_name}, device: {cta_taped.drive_device}")
    for fseq, block_id, _, member, size, adler32 in GNUTAR_TAPE_FILES:
        # "-" as output directory: only read and checksum the data, do not write it to disk
        command = f"sudo cta-test-gnutar-reader {cta_taped.drive_name} {cta_taped.drive_device} {GNUTAR_VID} {fseq} -"
        if by_block_id:
            command += f" {block_id}"
        output = cta_taped.exec_with_output(command)
        print(output)

        assert f'Tar member: "{member}", size {size} bytes' in output
        assert f"adler32: {adler32}" in output


def test_unload_gnutar_tape(cta_rmcd: CtaRmcdHost, cta_taped: CtaTapedHost) -> None:
    unload_tape(cta_rmcd, GNUTAR_TAPE_SLOT, cta_taped.drive_index)
