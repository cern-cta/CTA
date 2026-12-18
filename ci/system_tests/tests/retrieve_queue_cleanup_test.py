# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from system_tests.helpers.connections.remote_connection import ExecResult
from system_tests.helpers.error_expectations import ErrorExpectations
from system_tests.helpers.hosts import (
    CtaCliHost,
    EosClientHost,
    EosMgmHost,
)
from system_tests.helpers.hosts.disk.eos_client_host import prepare_response_for_path


@dataclass
class RetrieveQueueCleanupPaths:
    files: list[Path]
    tapes: list[list[str]]
    queue_cache_max_age_secs: int
    last_prepare_time: float | None = None


@pytest.fixture(scope="class")
def retrieve_queue_cleanup_paths(
    error_expectations: ErrorExpectations,
    eos_mgm: EosMgmHost,
    eos_client: EosClientHost,
    cta_cli: CtaCliHost,
    disk_instance_name: str,
    test_dir: Path,
    cta_storage_class: str,
) -> RetrieveQueueCleanupPaths:
    error_expectations.allow_message(
        "In RetrieveRequest::garbageCollect() [queue cleanup]: No VID available to requeue the "
        "request. Failing all jobs."
    )
    queue_cache_max_age_secs = 1  # Must match retrieveQueueCacheMaxAgeSecs of the default CI deployment
    copy_count = 3
    tapes = cta_cli.list_writable_tapes()
    assert len(tapes) >= copy_count
    tape_vids = [str(tape["vid"]) for tape in tapes[:copy_count]]
    tape_pool_names = [f"tp_{index}_copy" for index in range(1, copy_count + 1)]
    files: list[Path] = []

    for index, tape_pool_name in enumerate(tape_pool_names, start=1):
        copy_dir = test_dir / f"dir_{index}_copy"
        storage_class = f"{cta_storage_class}_{index}_copy"
        eos_mgm.exec(f"eos mkdir -p '{copy_dir}'")
        eos_mgm.exec(f"eos attr set sys.archive.storage_class='{storage_class}' '{copy_dir}'")
        cta_cli.exec(f"cta-admin tp add -n '{tape_pool_name}' --vo vo -p 0 -m 'Add temp tape pool'")
        cta_cli.exec(f"cta-admin tape ch --vid '{tape_vids[index - 1]}' --tapepool '{tape_pool_name}'")
        cta_cli.exec(f"cta-admin sc add -n '{storage_class}' -c {index} --vo vo -m 'Add temp storage class'")
        for copy_number in range(1, index + 1):
            cta_cli.exec(
                f"cta-admin archiveroute add --storageclass '{storage_class}' "
                f"--tapepool '{tape_pool_names[copy_number - 1]}' --copynb {copy_number} "
                "-m 'Add temp archive route'"
            )
        files.append(copy_dir / f"copy{index}_{uuid.uuid4()}")

    cta_cli.set_all_drives_up()

    # Submit every file before waiting so compatible archive jobs can share tape sessions.
    for file_path in files:
        eos_client.archive_file(disk_instance_name, file_path, Path("/etc/group"), wait=False)

    # Preserve archival and eviction checks for each file before stopping the drives.
    for file_path in files:
        eos_client.wait_for_file_archival(disk_instance_name, file_path, wait_timeout_secs=90)
        eos_client.wait_for_file_eviction(disk_instance_name, file_path, wait_timeout_secs=90)

    cta_cli.set_all_drives_down()
    return RetrieveQueueCleanupPaths(
        files, [tape_vids[:count] for count in range(1, copy_count + 1)], queue_cache_max_age_secs
    )


def _set_tape_states(cta_cli: CtaCliHost, tapes: list[str], states: list[str]) -> None:
    with ThreadPoolExecutor(max_workers=len(tapes)) as executor:
        futures = [
            executor.submit(cta_cli.transition_tape_state, vid, state)
            for vid, state in zip(tapes, states, strict=False)
        ]
        for future in futures:
            future.result()


def _restore_retrieve_tapes(cta_cli: CtaCliHost, tapes: list[str], *, queues_empty: bool = False) -> None:
    unique_tapes = sorted(set(tapes))
    # Only force cleanup when the test hasn't already verified that every queue is empty.
    if not queues_empty:
        for vid in unique_tapes:
            cta_cli.modify_tape_state(vid, "BROKEN", reason="Trigger cleanup", wait=False)
        for vid in unique_tapes:
            cta_cli.wait_for_tape_state(vid, "BROKEN")
        cta_cli.wait_for_queue_file_counts(dict.fromkeys(unique_tapes, 0))
    _set_tape_states(cta_cli, unique_tapes, ["ACTIVE"] * len(unique_tapes))


def _assert_prepare_response(response: dict[str, Any], path: Path, *, requested: bool, has_reqid: bool) -> None:
    path_response = prepare_response_for_path(response, path)
    assert path_response["path_exists"] is True
    assert path_response["requested"] is requested
    assert path_response["has_reqid"] is has_reqid
    error_text = path_response["error_text"]
    assert isinstance(error_text, str)
    if requested:
        assert error_text == ""
    else:
        assert error_text != ""


def _wait_for_cancelled_prepare(
    eos_client: EosClientHost, disk_instance_name: str, request_id: str, path: Path
) -> dict[str, Any]:
    deadline = time.monotonic() + 90
    while True:
        response = eos_client.query_prepare(disk_instance_name, request_id, [path])
        if prepare_response_for_path(response, path)["requested"] is False:
            return response
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"PREPARE {request_id} for {path} was not cancelled within 90 seconds. Last response: {response}"
            )
        time.sleep(1)


def _prepare_after_queue_cache_expiry(
    eos_client: EosClientHost,
    disk_instance_name: str,
    paths: list[Path],
    cleanup_paths: RetrieveQueueCleanupPaths,
) -> ExecResult:
    # Allow one extra second for the cache's whole-second timestamps; a zero age disables caching.
    if cleanup_paths.last_prepare_time is not None and cleanup_paths.queue_cache_max_age_secs > 0:
        cache_expiry_time = cleanup_paths.last_prepare_time + cleanup_paths.queue_cache_max_age_secs + 1
        time.sleep(max(0, cache_expiry_time - time.monotonic()))
    prepare = eos_client.prepare_files(disk_instance_name, paths)
    cleanup_paths.last_prepare_time = time.monotonic()
    return prepare


class TestRetrieveQueueCleanup:
    """Check tape selection, requeueing and per-file PREPARE results when tape states change."""

    @pytest.mark.parametrize(
        ("states", "selected_queue"),
        [
            (("DISABLED", "DISABLED", "ACTIVE"), 2),
            (("DISABLED", "ACTIVE", "DISABLED"), 1),
            (("REPACKING", "BROKEN", "DISABLED"), 2),
            (("BROKEN", "DISABLED", "REPACKING"), 1),
            (("BROKEN", "REPACKING", "EXPORTED"), None),
            (("REPACKING", "REPACKING", "REPACKING_DISABLED"), None),
        ],
    )
    def test_tape_state_queueing_priority(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        retrieve_queue_cleanup_paths: RetrieveQueueCleanupPaths,
        states: tuple[str, str, str],
        selected_queue: int | None,
    ) -> None:
        tapes = retrieve_queue_cleanup_paths.tapes[2]
        path = retrieve_queue_cleanup_paths.files[2]
        _set_tape_states(cta_cli, tapes, list(states))
        prepare = _prepare_after_queue_cache_expiry(
            eos_client, disk_instance_name, [path], retrieve_queue_cleanup_paths
        )
        assert prepare.success, prepare.stderr
        request_id = prepare.stdout.strip()
        assert request_id, "PREPARE succeeded without a request ID"
        if selected_queue is None:
            # EOS accepts PREPARE but exposes CTA's tape-unavailability error through QUERY PREPARE.
            response = eos_client.query_prepare(disk_instance_name, request_id, [path])
            _assert_prepare_response(response, path, requested=False, has_reqid=False)
            path_response = prepare_response_for_path(response, path)
            assert "temporarily unavailable" in path_response["error_text"], path_response

        cta_cli.wait_for_queue_file_counts({vid: int(index == selected_queue) for index, vid in enumerate(tapes)})

        if selected_queue is not None:
            abort = eos_client.abort_prepare(disk_instance_name, request_id, [path])
            assert abort.success, abort.stderr
        _restore_retrieve_tapes(cta_cli, tapes, queues_empty=selected_queue is None)

    @pytest.mark.parametrize(
        ("start_state", "end_state", "queue_preserved"),
        [
            ("ACTIVE", "REPACKING", False),
            ("ACTIVE", "BROKEN", False),
            ("ACTIVE", "EXPORTED", False),
            ("DISABLED", "REPACKING", False),
            ("DISABLED", "BROKEN", False),
            ("DISABLED", "EXPORTED", False),
            ("ACTIVE", "DISABLED", True),
            ("DISABLED", "ACTIVE", True),
        ],
    )
    def test_single_copy_queue_state_change(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        retrieve_queue_cleanup_paths: RetrieveQueueCleanupPaths,
        start_state: str,
        end_state: str,
        queue_preserved: bool,
    ) -> None:
        path = retrieve_queue_cleanup_paths.files[0]
        vid = retrieve_queue_cleanup_paths.tapes[0][0]
        cta_cli.transition_tape_state(vid, start_state)
        prepare = _prepare_after_queue_cache_expiry(
            eos_client, disk_instance_name, [path], retrieve_queue_cleanup_paths
        )
        assert prepare.success, prepare.stderr
        request_id = prepare.stdout.strip()
        assert request_id, "PREPARE succeeded without a request ID"
        _assert_prepare_response(
            eos_client.query_prepare(disk_instance_name, request_id, [path]),
            path,
            requested=True,
            has_reqid=True,
        )
        cta_cli.wait_for_queue_file_counts({vid: 1})

        cta_cli.transition_tape_state(vid, end_state)
        if queue_preserved:
            response = eos_client.query_prepare(disk_instance_name, request_id, [path])
        else:
            response = _wait_for_cancelled_prepare(eos_client, disk_instance_name, request_id, path)
        _assert_prepare_response(response, path, requested=queue_preserved, has_reqid=queue_preserved)
        cta_cli.wait_for_queue_file_counts({vid: int(queue_preserved)})

        abort = eos_client.abort_prepare(disk_instance_name, request_id, [path])
        assert abort.success, abort.stderr
        _restore_retrieve_tapes(cta_cli, [vid], queues_empty=not queue_preserved)

    @pytest.mark.parametrize(
        ("start_states", "start_queue", "end_states", "end_queue"),
        [
            (("ACTIVE", "DISABLED"), 0, ("REPACKING", "ACTIVE"), 1),
            (("DISABLED", "ACTIVE"), 1, ("DISABLED", "BROKEN"), 0),
            (("ACTIVE", "BROKEN"), 0, ("REPACKING", "BROKEN"), None),
            # Both tapes end BROKEN: job must fail immediately, not get stuck on the broken alternate.
            (("ACTIVE", "BROKEN"), 0, ("BROKEN", "BROKEN"), None),
            # Active tape breaks while the only alternate is DISABLED: must fall back to DISABLED.
            (("ACTIVE", "DISABLED"), 0, ("BROKEN", "DISABLED"), 1),
        ],
    )
    def test_two_copy_queue_state_change(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        retrieve_queue_cleanup_paths: RetrieveQueueCleanupPaths,
        start_states: tuple[str, str],
        start_queue: int,
        end_states: tuple[str, str],
        end_queue: int | None,
    ) -> None:
        path = retrieve_queue_cleanup_paths.files[1]
        tapes = retrieve_queue_cleanup_paths.tapes[1]
        _set_tape_states(cta_cli, tapes, list(start_states))
        prepare = _prepare_after_queue_cache_expiry(
            eos_client, disk_instance_name, [path], retrieve_queue_cleanup_paths
        )
        assert prepare.success, prepare.stderr
        request_id = prepare.stdout.strip()
        assert request_id, "PREPARE succeeded without a request ID"
        _assert_prepare_response(
            eos_client.query_prepare(disk_instance_name, request_id, [path]),
            path,
            requested=True,
            has_reqid=True,
        )
        cta_cli.wait_for_queue_file_counts({vid: int(index == start_queue) for index, vid in enumerate(tapes)})

        # Change the tape without the queue first, matching the original race-avoidance ordering.
        for index in (1 - start_queue, start_queue):
            cta_cli.transition_tape_state(tapes[index], end_states[index])

        if end_queue is None:
            response = _wait_for_cancelled_prepare(eos_client, disk_instance_name, request_id, path)
            _assert_prepare_response(response, path, requested=False, has_reqid=False)
        cta_cli.wait_for_queue_file_counts({vid: int(index == end_queue) for index, vid in enumerate(tapes)})

        abort = eos_client.abort_prepare(disk_instance_name, request_id, [path])
        assert abort.success, abort.stderr
        _restore_retrieve_tapes(cta_cli, tapes, queues_empty=end_queue is None)

    def test_three_copy_requeue_prefers_active_over_disabled(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        retrieve_queue_cleanup_paths: RetrieveQueueCleanupPaths,
    ) -> None:
        """Verify that when re-routing after a tape break, an ACTIVE alternate is chosen over a DISABLED one.

        When a file has copies on two ACTIVE tapes and one DISABLED tape, breaking the
        tape holding the queued job must route it to the other ACTIVE copy — not the
        DISABLED one — regardless of copy-number ordering.

        Setup: three-copy file with tape_0=ACTIVE (copy 1), tape_1=DISABLED (copy 2),
        tape_2=ACTIVE (copy 3).  Both ACTIVE tapes are candidates from the start so the
        routing-statistics cache already knows tape_2 is ACTIVE before the break; this
        avoids a stale-cache false-negative where an earlier BROKEN state for tape_2
        would persist in memory during the cleanup decision.
        """
        path = retrieve_queue_cleanup_paths.files[2]
        tape_0, tape_1, tape_2 = retrieve_queue_cleanup_paths.tapes[2]
        request_id = ""

        try:
            # tape_0 (copy 1) and tape_2 (copy 3) are ACTIVE; tape_1 (copy 2) is DISABLED.
            # The routing may land the job on either ACTIVE tape — we detect it dynamically.
            _set_tape_states(cta_cli, [tape_0, tape_1, tape_2], ["ACTIVE", "DISABLED", "ACTIVE"])
            prepare = _prepare_after_queue_cache_expiry(
                eos_client, disk_instance_name, [path], retrieve_queue_cleanup_paths
            )
            assert prepare.success, prepare.stderr
            request_id = prepare.stdout.strip()
            assert request_id, "PREPARE succeeded without a request ID"
            _assert_prepare_response(
                eos_client.query_prepare(disk_instance_name, request_id, [path]),
                path,
                requested=True,
                has_reqid=True,
            )

            # Detect which ACTIVE tape received the job; tape_1 (DISABLED) must never win.
            initial_tape: str | None = None
            other_active: str | None = None
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                queues = json.loads(cta_cli.exec_with_output("cta-admin --json showqueues"))
                counts = {
                    t: sum(int(q["queuedFiles"]) for q in queues if q["vid"] == t) for t in (tape_0, tape_1, tape_2)
                }
                assert counts[tape_1] == 0, f"Initial PREPARE incorrectly routed to DISABLED tape {tape_1}"
                if counts[tape_0] == 1 and counts[tape_2] == 0:
                    initial_tape, other_active = tape_0, tape_2
                    break
                if counts[tape_0] == 0 and counts[tape_2] == 1:
                    initial_tape, other_active = tape_2, tape_0
                    break
                time.sleep(1)
            assert initial_tape is not None, "Job did not appear on an ACTIVE tape within 30 seconds"
            assert other_active is not None

            # Break the tape that holds the job; the re-routing must pick the other
            # ACTIVE tape (other_active), not tape_1 (DISABLED).
            cta_cli.transition_tape_state(initial_tape, "BROKEN")

            expected_counts = {tape_0: 0, tape_1: 0, tape_2: 0}
            expected_counts[other_active] = 1
            cta_cli.wait_for_queue_file_counts(expected_counts)
            _assert_prepare_response(
                eos_client.query_prepare(disk_instance_name, request_id, [path]),
                path,
                requested=True,
                has_reqid=True,
            )
        finally:
            if request_id:
                abort = eos_client.abort_prepare(disk_instance_name, request_id, [path])
                assert abort.success, abort.stderr
            _restore_retrieve_tapes(cta_cli, [tape_0, tape_1, tape_2])

    def test_multi_file_prepare_failure_does_not_affect_other_file(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        retrieve_queue_cleanup_paths: RetrieveQueueCleanupPaths,
    ) -> None:
        single_copy_path, two_copy_path = retrieve_queue_cleanup_paths.files[:2]
        paths = [single_copy_path, two_copy_path]
        tapes = retrieve_queue_cleanup_paths.tapes[1]
        unavailable_vid, available_vid = tapes
        request_id = ""

        try:
            # The first file has no eligible copy; the second can still use its other tape.
            _set_tape_states(cta_cli, tapes, ["REPACKING", "ACTIVE"])
            prepare = _prepare_after_queue_cache_expiry(
                eos_client, disk_instance_name, paths, retrieve_queue_cleanup_paths
            )
            assert prepare.success, prepare.stderr
            request_id = prepare.stdout.strip()
            assert request_id, "PREPARE succeeded without a request ID"

            response = eos_client.query_prepare(disk_instance_name, request_id, paths)
            _assert_prepare_response(response, single_copy_path, requested=False, has_reqid=False)
            failed_response = prepare_response_for_path(response, single_copy_path)
            assert "temporarily unavailable" in failed_response["error_text"], failed_response
            _assert_prepare_response(response, two_copy_path, requested=True, has_reqid=True)
            cta_cli.wait_for_queue_file_counts({unavailable_vid: 0, available_vid: 1})
        finally:
            try:
                if request_id:
                    # Only the accepted file has a request to abort.
                    abort = eos_client.abort_prepare(disk_instance_name, request_id, [two_copy_path])
                    assert abort.success, abort.stderr
            finally:
                _restore_retrieve_tapes(cta_cli, tapes)

    def test_multi_file_cancellation_does_not_affect_other_file(
        self,
        eos_client: EosClientHost,
        cta_cli: CtaCliHost,
        disk_instance_name: str,
        retrieve_queue_cleanup_paths: RetrieveQueueCleanupPaths,
    ) -> None:
        single_copy_path, two_copy_path = retrieve_queue_cleanup_paths.files[:2]
        paths = [single_copy_path, two_copy_path]
        tapes = retrieve_queue_cleanup_paths.tapes[1]
        source_vid, fallback_vid = tapes
        request_id = ""

        try:
            # Prefer the shared ACTIVE tape for both files over the second file's DISABLED copy.
            _set_tape_states(cta_cli, tapes, ["ACTIVE", "DISABLED"])
            prepare = _prepare_after_queue_cache_expiry(
                eos_client, disk_instance_name, paths, retrieve_queue_cleanup_paths
            )
            assert prepare.success, prepare.stderr
            request_id = prepare.stdout.strip()
            assert request_id, "PREPARE succeeded without a request ID"

            response = eos_client.query_prepare(disk_instance_name, request_id, paths)
            for path in paths:
                _assert_prepare_response(response, path, requested=True, has_reqid=True)
            cta_cli.wait_for_queue_file_counts({source_vid: 2, fallback_vid: 0})

            # Enable the fallback before removing the shared tape from retrieval eligibility.
            cta_cli.transition_tape_state(fallback_vid, "ACTIVE")
            cta_cli.transition_tape_state(source_vid, "REPACKING")
            _wait_for_cancelled_prepare(eos_client, disk_instance_name, request_id, single_copy_path)
            cta_cli.wait_for_queue_file_counts({source_vid: 0, fallback_vid: 1})

            # Query both paths under the original request ID to verify their independent outcomes.
            response = eos_client.query_prepare(disk_instance_name, request_id, paths)
            _assert_prepare_response(response, single_copy_path, requested=False, has_reqid=False)
            _assert_prepare_response(response, two_copy_path, requested=True, has_reqid=True)
        finally:
            try:
                if request_id:
                    abort = eos_client.abort_prepare(disk_instance_name, request_id, paths)
                    assert abort.success, abort.stderr
            finally:
                _restore_retrieve_tapes(cta_cli, tapes)
