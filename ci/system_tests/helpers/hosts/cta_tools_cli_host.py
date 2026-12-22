# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import time
from collections import Counter
from collections.abc import Callable
from typing import Any

from system_tests.helpers.connections.remote_connection import RemoteConnection
from system_tests.helpers.utils.timeout import Timeout

from .remote_host import RemoteHost


class CtaToolsCliHost(RemoteHost):
    def __init__(self, conn: RemoteConnection) -> None:
        super().__init__(conn)

    def get_drive_status(self, drive_name: str) -> str:
        output = self.exec_with_output(f"cta-admin --json drive ls {drive_name}")
        drive_list = json.loads(output)

        if len(drive_list) == 0:
            raise RuntimeError(f"Failed to find drive: {drive_name}")

        drive = drive_list[0]
        if drive["driveName"] == drive_name:
            return drive["driveStatus"]

        raise RuntimeError(f"Failing to find drive status for drive: {drive_name}")

    def wait_for_drive_status(self, drive_name: str, desired_status: str, *, timeout: int = 20) -> None:
        print(f"Waiting for drives {drive_name} to be {desired_status}")
        for _ in range(timeout):
            drives_info = json.loads(self.exec_with_output(f"cta-admin --json drive ls '{drive_name}'"))
            if drives_info and all(drive["driveStatus"] == desired_status for drive in drives_info):
                print(f"Drives {drive_name} are set {desired_status}")
                return
            time.sleep(1)
        print("Drives failed to reach desired drive status. Printing current status:")
        self.exec("cta-admin drive ls")
        raise RuntimeError(f"Timeout reached while trying to put drives to: {desired_status}")

    def wait_for_drives_to_stop_transferring(self, *, timeout: int = 60) -> None:
        print("Waiting for drives to stop transferring")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            drives = json.loads(self.exec_with_output("cta-admin --json drive ls"))
            if not any(drive["driveStatus"] == "TRANSFERING" for drive in drives):
                print("No drives are transferring")
                return
            time.sleep(1)
        raise TimeoutError(f"Drives did not stop transferring within {timeout} seconds")

    def set_drive_up(self, drive_name: str, *, wait: bool = True) -> None:
        self.exec(f"cta-admin dr up '{drive_name}' --reason 'Setting drive up'")
        if wait:
            self.wait_for_drive_status(drive_name, "UP")

    def set_drive_down(self, drive_name: str, *, wait: bool = True) -> None:
        self.exec(f"cta-admin dr down '{drive_name}' --reason 'Setting drive down'")
        if wait:
            self.wait_for_drive_status(drive_name, "DOWN")

    def set_all_drives_up(self, *, wait: bool = True) -> None:
        self.set_drive_up(".*", wait=wait)

    def set_all_drives_down(self, *, wait: bool = True) -> None:
        self.set_drive_down(".*", wait=wait)

    def list_all_tape_vids(self) -> list[str]:
        output = self.exec_with_output("cta-admin --json tape ls --all")
        tape_list = json.loads(output)
        return [tape["vid"] for tape in tape_list]

    def file_exists_in_cta(self, vid: str, archive_id: str) -> bool:
        # Ls by --id is annoying because it will exit with a failure if the id does not exist
        return int(self.exec_with_output(f"cta-admin --json tf ls -v {vid} | grep {archive_id} | wc -l")) == 1

    def get_single_ls_item(
        self,
        ls_command: str,
        filter_func: Callable[[dict[str, Any]], bool],
    ) -> dict[str, Any]:
        ls_out = self.exec_with_output("cta-admin --json " + ls_command)
        ls_json = json.loads(ls_out)
        # If only cta-admin was a well designed API we wouldn't have to do this...
        filtered_list = list(filter(filter_func, ls_json))
        assert len(filtered_list) == 1
        return filtered_list[0]

    def list_writable_tapes(self) -> list[dict[str, Any]]:
        tape_ls_json = json.loads(self.exec_with_output("cta-admin --json tape ls --all"))
        return [tape for tape in tape_ls_json if not tape.get("full", False)]

    def _written_tapes(self) -> list[dict[str, Any]]:
        # A zero last fSeq rules out unwritten and reclaimed tapes.
        # TAPE.NB_MASTER_FILES and TAPE.DATA_IN_BYTES are cumulative and can stay positive after repack.
        # Callers must check TAPE_FILE for the files still on each candidate tape.
        tapes = json.loads(self.exec_with_output("cta-admin --json tape ls --all"))
        return [tape for tape in tapes if int(tape["lastFseq"]) > 0]

    def get_first_vid_containing_files(self) -> str:
        for tape in self._written_tapes():
            vid = str(tape["vid"])
            if self.get_number_of_files_on_tape(vid) > 0:
                return vid
        raise RuntimeError("Failed to find a VID to repack")

    def get_first_vid_with_single_copy_files(self, min_files: int = 1) -> str:
        """Return the first active VID with at least `min_files` live files, each with exactly one copy.

        Each tape-file row represents one copy, so counting archive IDs across all tapes gives the copy counts.
        One `tf ls` per archive ID took minutes on a 2000-file tape.
        """
        files_per_vid: dict[str, list[str]] = {}
        copy_count: Counter[str] = Counter()
        for tape in self._written_tapes():
            vid = str(tape["vid"])
            tapefiles = json.loads(self.exec_with_output(f"cta-admin --json tf ls --vid {vid}"))
            archive_ids = [str(tf["af"]["archiveId"]) for tf in tapefiles]
            # Copies on unavailable tapes still count, but those tapes cannot be repack sources.
            copy_count.update(archive_ids)
            if tape["state"] == "ACTIVE" and len(archive_ids) >= min_files:
                files_per_vid[vid] = archive_ids
        for vid, archive_ids in files_per_vid.items():
            if all(copy_count[archive_id] == 1 for archive_id in archive_ids):
                return vid
        raise RuntimeError(f"Failed to find a VID with at least {min_files} single-copy file(s)")

    def get_number_of_files_on_tape(self, vid: str) -> int:
        tapefile_json = self.exec_with_output(f"cta-admin --json tf ls --vid {vid}")
        return len(json.loads(tapefile_json))

    def wait_for_tape_state(self, vid: str, expected_state: str, *, timeout_secs: int = 60) -> None:
        deadline = time.time() + timeout_secs
        while time.time() < deadline:
            tape_json = json.loads(
                self.exec_with_output(f"cta-admin --json tape ls --state {expected_state} --vid {vid}")
            )
            if any(tape.get("vid") == vid for tape in tape_json):
                return
            time.sleep(1)
        raise TimeoutError(f"Tape {vid} did not reach state {expected_state} within {timeout_secs} seconds")

    def modify_tape_state(self, vid: str, state: str, reason: str = "Testing", wait: bool = True) -> None:
        print(f"Marking tape {vid} as {state}")
        self.exec(f"cta-admin tape ch --state {state} --reason '{reason}' --vid {vid}")
        if wait:
            self.wait_for_tape_state(vid, state)

    def transition_tape_state(self, vid: str, state: str, *, cache_delay_secs: float = 0) -> None:
        """Change state through REPACKING when either endpoint is REPACKING_DISABLED.

        Pass the deployment's tape cache max age as cache_delay_secs when caching is enabled, so later requests do not
        use a cached tape state.
        """
        tape_list = json.loads(self.exec_with_output(f"cta-admin --json tape ls --vid '{vid}'"))
        if len(tape_list) != 1:
            raise RuntimeError(f"Expected exactly one tape for VID {vid}, found {len(tape_list)}")

        current_state = tape_list[0]["state"]
        if current_state == "REPACKING_DISABLED" or state == "REPACKING_DISABLED":
            self.modify_tape_state(vid, "REPACKING")
            time.sleep(cache_delay_secs)

        self.modify_tape_state(vid, state)
        time.sleep(cache_delay_secs)

    def remove_repack_request(self, vid: str) -> None:
        print(f"Removing repack request for {vid}")
        result = self.exec(f"cta-admin repack rm --vid {vid}", capture_output=True, throw_on_failure=False)
        if not result.success and "not present" not in result.stderr and "No repack request" not in result.stderr:
            raise RuntimeError(f"cta-admin repack rm failed unexpectedly for {vid}: {result.stderr}")

    def reclaim_tape(self, vid: str) -> None:
        print(f"Reclaiming tape {vid}")
        self.exec(f"cta-admin tape reclaim --vid {vid}")

    def remove_all_tape_files_from_vid(self, vid: str, disk_instance: str) -> None:
        """Remove every TAPE_FILE entry on a VID. Skips files where this is the last copy (tf rm safety guard)."""
        tapefile_list = json.loads(self.exec_with_output(f"cta-admin --json tf ls --vid {vid}"))
        for tf_entry in tapefile_list:
            archive_id = tf_entry["af"]["archiveId"]
            result = self.exec(
                f"cta-admin tf rm -v {vid} -i {disk_instance} -I {archive_id} -r 'Test cleanup'",
                capture_output=True,
                throw_on_failure=False,
            )
            if not result.success and "because it is the only copy" not in result.stderr:
                raise RuntimeError(
                    f"cta-admin tf rm failed unexpectedly for archive_id={archive_id} on {vid}: {result.stderr}"
                )

    def has_repack_request(self, vid: str) -> bool:
        try:
            re_ls_json = json.loads(self.exec_with_output(f"cta-admin --json re ls --vid {vid}"))
            return len(re_ls_json) > 0
        except json.JSONDecodeError:
            return False

    def retrieve_queue_empty(self, vid: str | None = None) -> bool:
        queues = json.loads(self.exec_with_output("cta-admin --json showqueues"))
        return not any(queue["mountType"] == "RETRIEVE" and (vid is None or queue["vid"] == vid) for queue in queues)

    def retrieve_queue_file_count(self, vid: str | None = None) -> int:
        queues = json.loads(self.exec_with_output("cta-admin --json showqueues"))
        return sum(
            int(queue["queuedFiles"])
            for queue in queues
            if queue["mountType"] == "RETRIEVE" and (vid is None or queue["vid"] == vid)
        )

    def count_files_in_queue(self, vid: str) -> int:
        queues = json.loads(self.exec_with_output("cta-admin --json showqueues"))
        for queue in queues:
            if queue["vid"] == vid:
                return int(queue["queuedFiles"])
        return 0

    def wait_for_queue_file_counts(self, expected_file_counts: dict[str, int], *, wait_timeout_secs: int = 20) -> None:
        """Wait until one showqueues snapshot has the expected file counts for every supplied VID."""
        actual_file_counts: dict[str, int] = {}
        with Timeout(wait_timeout_secs) as timeout:
            while not timeout.expired:
                queues = json.loads(self.exec_with_output("cta-admin --json showqueues"))
                actual_file_counts = {
                    vid: sum(int(queue["queuedFiles"]) for queue in queues if queue["vid"] == vid)
                    for vid in expected_file_counts
                }
                if actual_file_counts == expected_file_counts:
                    return
                time.sleep(1)
        raise TimeoutError(
            f"Queues did not reach the expected file counts within {wait_timeout_secs} seconds. "
            f"Expected: {expected_file_counts}; actual: {actual_file_counts}"
        )

    def wait_for_repack_request_launch(self, vid: str, wait_timeout_secs: int = 30) -> None:
        print(f"Waiting for the launch of the repack request on VID {vid}...")
        with Timeout(wait_timeout_secs) as t:
            while not self.has_repack_request(vid) and not t.expired:
                time.sleep(1)
            if t.expired:
                raise TimeoutError(
                    f"No repack request appeared for VID {vid} within timeout of {wait_timeout_secs} seconds"
                )
        print("Repack request launched")

    def wait_for_repack_request_expansion(self, vid: str, wait_timeout_secs: int = 30) -> None:
        print(f"Waiting for repack request expansion on VID {vid}...")
        tape_json = json.loads(self.exec_with_output(f"cta-admin --json tape ls --vid {vid}"))
        last_fseq = tape_json[0]["lastFseq"]
        with Timeout(wait_timeout_secs) as t:
            last_expanded_fseq = 0
            while not t.expired:
                try:
                    repack_json = json.loads(self.exec_with_output(f"cta-admin --json re ls --vid {vid}"))
                except json.JSONDecodeError:
                    # The CLI can return empty output before the request becomes visible.
                    repack_json = []
                if repack_json:
                    last_expanded_fseq = repack_json[0]["lastExpandedFseq"]
                    if last_expanded_fseq == last_fseq:
                        print("Repack request expanded")
                        return
                time.sleep(1)
        raise TimeoutError(
            f"Repack request for VID {vid} failed to expand within timeout of {wait_timeout_secs} "
            f"seconds. Last fSeq on tape: {last_fseq}, last expanded fSeq: {last_expanded_fseq}"
        )

    def wait_for_queue_to_empty(self, vid: str | None = None, wait_timeout_secs: int = 30) -> None:
        queue_description = f" of {vid}" if vid is not None else ""
        print(f"Waiting for retrieve queue{queue_description} to be empty...")
        with Timeout(wait_timeout_secs) as t:
            while not self.retrieve_queue_empty(vid) and not t.expired:
                time.sleep(1)
            if t.expired:
                raise TimeoutError(
                    f"Retrieve queue{queue_description} failed to empty within timeout of {wait_timeout_secs} seconds."
                )
        print("Retrieve queue empty")
