# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Scale run with deliberate failures, proving the postgres scheduler recovers every file.

The run drives the stress workload through three failure classes at once, each individually
recoverable by construction, and then asserts zero loss and empty queues:

1. Tape overruns. The SIM_FAIL media type holds ~4,000 files, one taped fetch holds up to
   20,000, so most mounts hit end of tape and requeue the remainder. Requeueing preserves the
   retry counters, so this class never consumes a retry.
2. Injected drive faults. The virtual drive fails a file once at its HDR1 label (see
   vtl::VirtualMediaSimulationConfig). A write fault ends the session the way a real drive
   error does: the failed file spends one retry and the rest of the fetch requeues unchanged.
   A read fault fails only the one file and the mount continues. A spent-fault marker on the
   library volume bounds the injection to one fault per file and direction, so no retry
   budget can run out from injection alone.
3. Killed pods. One taped pod dies mid-transfer, which strands its mount's jobs until the
   inactive-mount routines reconcile them against the catalogue and requeue or replay them.
   One disk-report maintd pod dies mid-batch, which strands IS_REPORTING rows until
   ResubmitInactiveReportingRoutine reclaims them. Both routines run with
   ageForCollectionSecs=240 (presets/cta/tests/stress-scale-fail.yaml).

Because every class is recoverable, the archive and retrieve waits tolerate zero missing
files, unlike stress_test.py. A loss here is a scheduler regression, not noise.
"""

import asyncio
import contextlib
import json
import random
import re
import time
import tomllib
from pathlib import Path

import pytest

from system_tests.helpers.hosts import CtaToolsCliHost, EosClientHost, EosMgmHost, SchedulerPostgresHost
from system_tests.helpers.test_config import TestConfig
from system_tests.helpers.test_env import TestEnv
from system_tests.helpers.utils import Timeout
from system_tests.tests.stress_test import PrequeueParams, StressParams

# The cleanup cadence this run deploys: ageForCollectionSecs plus sleepIntervalSecs from
# presets/cta/tests/stress-scale-fail.yaml and presets/cta/tests/stress-scale.yaml.
RECOVERY_AGE_SEC = 240
RECOVERY_POLL_SEC = 60


@pytest.fixture(scope="module")
def stress_params(test_config: TestConfig, pytestconfig: pytest.Config) -> StressParams:
    # Same override mechanism as stress_test.py: config/stress-scale-fail.toml comes in
    # through --stress-config.
    params = test_config["tests"]["stress"].copy()
    prequeue = params.pop("prequeue").copy()

    if path := pytestconfig.getoption("--stress-config"):
        with path.open("rb") as config_file:
            overrides = tomllib.load(config_file)
        prequeue.update(overrides.pop("prequeue", {}))
        params.update(overrides)

    return StressParams(prequeue=PrequeueParams(**prequeue), **params)


# =========================================================================
#  Tests
# =========================================================================


def test_update_setup_for_max_powerrrr(
    stress_params: StressParams, env: TestEnv, cta_tools_cli: CtaToolsCliHost, eos_mgm: EosMgmHost
) -> None:
    num_drives: int = len(env.cta_taped)
    cta_tools_cli.exec(f"cta-admin vo ch --vo vo --writemaxdrives {num_drives} --readmaxdrives {num_drives}")
    cta_tools_cli.exec(
        "cta-admin mp ch --name ctasystest --minarchiverequestage 100 --minretrieverequestage "
        '100 --comment "Longer min ages"'
    )
    eos_mgm.exec('eos debug warning "*"')
    eos_mgm.exec(f"eos space config default space.wfe.ntx={stress_params.eos_wfe_ntx}")
    eos_mgm.exec(f"eos space config default space.wfe.interval={stress_params.eos_wfe_interval_secs}")

    # Filesystem IDs can have gaps after an FST restarts.
    filesystems = eos_mgm.exec_with_output("eos fs ls -m | grep -Fw 'stat.boot=booted'")
    for line in filesystems.splitlines():
        match = re.search(r"(?:^|\s)id=(\d+)\b", line)
        assert match, f"Missing EOS filesystem ID in {line}"
        eos_mgm.exec(f"eos fs config {match[1]} scaninterval=0")


@pytest.mark.asyncio
async def test_generate_and_copy_files(
    cta_tools_cli: CtaToolsCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    stress_params: StressParams,
    test_dir: Path,
    remote_scripts_dir: Path,
) -> None:
    # Mechanically identical to stress_test.py's test of the same name.
    eos_client.copy_to(remote_scripts_dir / "eos_client" / "xrootd_archive.py", Path("/tmp/xrootd_archive.py"))
    eos_client.copy_to(remote_scripts_dir / "eos_client" / "count_files.py", Path("/tmp/count_files.py"))
    mgm_ip = eos_mgm.get_ip()
    total_file_count = stress_params.num_files_per_dir * stress_params.num_dirs

    print("Using the following parameters:")
    print(f"\tTotal files: {total_file_count}")
    print(f"\tFile size: {stress_params.file_size}")
    print(f"\tPrequeueing: {stress_params.prequeue.enabled}")
    print(f"\tFiles to put drives up: {stress_params.prequeue.num_files_to_put_drives_up}")

    if stress_params.prequeue.enabled:
        cta_tools_cli.set_all_drives_down()
    else:
        cta_tools_cli.set_all_drives_up()

    for subdir in range(stress_params.num_dirs):
        eos_mgm.mkdir(test_dir / str(subdir))

    timer_start = time.time()
    archive_command = (
        f"python3 -u /tmp/xrootd_archive.py "
        f"--eos-host {mgm_ip} "
        f"--dest-dir {test_dir} "
        f"--num-files-per-dir {stress_params.num_files_per_dir} "
        f"--num-dirs {stress_params.num_dirs} "
        f"--num-procs {stress_params.io_threads} "
        f"--file-size {stress_params.file_size} "
        f"--batch-size {stress_params.batch_size}"
    )
    if stress_params.write_files_in_chunks:
        archive_command += " --write-files-in-chunks"
    archive_future = eos_client.exec_async(archive_command)
    print("Archive process started")

    drives_up = not stress_params.prequeue.enabled
    stop_monitoring = asyncio.Event()

    async def monitor_copy_and_put_drives_up() -> None:
        nonlocal drives_up
        while not stop_monitoring.is_set():
            num_files_so_far = eos_client.count_files_in_namespace(
                eos_host=mgm_ip,
                dest_dir=test_dir,
                num_dirs=stress_params.num_dirs,
                count_procs=5,
            )
            print(f"\t[copy monitor] {num_files_so_far}/{total_file_count} files created", flush=True)

            if not drives_up:
                if num_files_so_far >= stress_params.prequeue.num_files_to_put_drives_up:
                    print("\tThreshold reached — putting drives UP", flush=True)
                    cta_tools_cli.set_all_drives_up(wait=False)
                    drives_up = True
                elif time.time() - timer_start > stress_params.prequeue.timeout_to_put_drives_up_sec:
                    print("\tTimeout reached — putting drives UP", flush=True)
                    cta_tools_cli.set_all_drives_up(wait=False)
                    drives_up = True

            sleep_time = (
                stress_params.prequeue.check_interval_sec if not drives_up else stress_params.check_copy_interval_sec
            )
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop_monitoring.wait(), sleep_time)

    monitor_task = asyncio.create_task(monitor_copy_and_put_drives_up())
    try:
        exec_result = await archive_future
    finally:
        stop_monitoring.set()
        await monitor_task

    if stress_params.prequeue.enabled and not drives_up:
        print("\tDisregarding drive-up threshold as it is larger than total files — putting drives UP now")
        cta_tools_cli.set_all_drives_up(wait=False)

    if exec_result.stdout:
        print(f"Archive script output:\n{exec_result.stdout}")
    if not exec_result.success:
        print("Archive process failed")
        print(exec_result.stderr)

    num_files_copied = eos_client.count_files_in_namespace(
        eos_host=mgm_ip,
        dest_dir=test_dir,
        num_dirs=stress_params.num_dirs,
        count_procs=5,
    )
    assert num_files_copied == total_file_count, (
        f"Only {num_files_copied}/{total_file_count} files reached EOS; the copy itself failed, "
        f"so the archival assertions below would be meaningless"
    )
    print(f"All {total_file_count} files copied to {test_dir} in {time.time() - timer_start:.1f}s")


def test_disrupt_archive_mount(env: TestEnv, cta_tools_cli: CtaToolsCliHost) -> None:
    """Kill one taped pod while its drive transfers, to create a genuine dead mount.

    Whatever that mount owned stays queued with its mount id until the inactive-mount routines
    reconcile it against the catalogue, requeue the copies the tape never got and replay the
    reports of the copies it did. Restarting the pod, not just the process, matches what the
    routines have to handle in production: no graceful shutdown path runs.

    Drives went up moments ago, so the test waits for the first transfers instead of sampling
    once. It skips only when nothing transfers within the window: killing an idle drive proves
    nothing about mount recovery.
    """
    taped_hosts = {t.drive_name: t for t in env.cta_taped}
    transferring: list[str] = []
    with Timeout(300) as t:
        while not t.expired:
            drives = json.loads(cta_tools_cli.exec_with_output("cta-admin --json drive ls"))
            transferring = [d["driveName"] for d in drives if d["driveStatus"] == "TRANSFERING"]
            if transferring:
                break
            print("\tNo drive transferring yet, waiting", flush=True)
            time.sleep(10)
    if not transferring:
        pytest.skip("No drive started transferring within the wait window; nothing to disrupt")

    victim = random.choice(transferring)  # noqa: S311, the choice needs no crypto strength
    host = taped_hosts.get(victim)
    if host is None:
        pytest.skip(f"Drive {victim} has no matching taped host in this environment")

    print(f"Disrupting archive mount: killing the taped pod of drive {victim}")
    host.restart(wait_for_restart=True)
    print(f"taped pod of drive {victim} restarted")


def test_disrupt_report_batch(env: TestEnv, scheduler_postgres: SchedulerPostgresHost) -> None:
    """Kill one disk-report maintd pod mid-batch.

    The rows it was reporting stay flagged IS_REPORTING. Only ResubmitInactiveReportingRoutine
    clears that flag (after RECOVERY_AGE_SEC); the graceful shutdown path that would clear it
    never runs here. The other replica keeps reporting meanwhile (stress-scale.yaml deploys 2).

    The test waits until a batch is actually claimed (some row flags IS_REPORTING), so the kill
    lands mid-batch and not in a gap between batches. The kill still happens after a quiet
    window: a pod restart alone is worth keeping in the run.
    """
    # The archive phase is in flight here, so the archive reporter is the pod whose death
    # strands a batch. The retrieve reporter idles at this point.
    report_hosts = [h for h in env.cta_maintd if "diskreportarchive" in h.name.lower().replace("-", "")]
    if not report_hosts:
        pytest.skip("No diskReportArchive maintd pods found in this environment")

    sql = "SELECT COUNT(*) FROM ARCHIVE_ACTIVE_QUEUE WHERE IS_REPORTING IS TRUE"
    claimed = 0
    with Timeout(300) as t:
        while not t.expired:
            claimed = int(scheduler_postgres.run_sql(sql).strip())
            if claimed > 0:
                break
            print("\tNo report batch claimed yet, waiting", flush=True)
            time.sleep(5)
    print(f"\t{claimed} row(s) flagged IS_REPORTING at kill time")

    victim = random.choice(report_hosts)  # noqa: S311, the choice needs no crypto strength
    print(f"Disrupting report batch: killing maintd pod {victim.name}")
    victim.restart(wait_for_restart=True)
    print(f"maintd pod {victim.name} restarted")


def test_wait_for_archival(eos_mgm: EosMgmHost, stress_params: StressParams, test_dir: Path) -> None:
    num_missing_files, loss_percent = eos_mgm.wait_for_archival_in_directory(
        archive_dir_path=test_dir,
        check_archive_interval_sec=stress_params.check_archive_interval_sec,
        max_no_progress_intervals=stress_params.max_no_progress_intervals,
    )
    print(f"Missing files: {num_missing_files}")
    print(f"Loss: {loss_percent:.2f}%")

    # Zero tolerance, unlike stress_test.py: every injected failure class is individually
    # recoverable (module docstring), so a missing file means a retry budget ran out or a
    # recovery routine failed to reclaim work. Both are regressions, not noise.
    assert num_missing_files == 0, (
        f"{num_missing_files} files were not archived despite every injected failure being "
        f"individually recoverable; see the module docstring for why this should be impossible"
    )


def test_kinit_poweruser(eos_client: EosClientHost, krb5_realm: str) -> None:
    """Initialize Kerberos credentials for poweruser1 (needed for retrieve)."""
    eos_client.exec("mkdir -p /tmp/poweruser1")
    eos_client.exec(f"KRB5CCNAME=/tmp/poweruser1/krb5cc_0 kinit -kt /root/poweruser1.keytab poweruser1@{krb5_realm}")


@pytest.mark.asyncio
async def test_request_files_for_retrieve(
    cta_tools_cli: CtaToolsCliHost,
    eos_client: EosClientHost,
    eos_mgm: EosMgmHost,
    stress_params: StressParams,
    test_dir: Path,
    remote_scripts_dir: Path,
) -> None:
    # Mechanically identical to stress_test.py's test of the same name. The injected retrieve
    # faults and the tape mount churn happen underneath; no extra disruption is needed here.
    eos_client.copy_to(remote_scripts_dir / "eos_client" / "xrootd_retrieve.py", Path("/tmp/xrootd_retrieve.py"))
    archive_directory = test_dir
    mgm_ip = eos_mgm.get_ip()

    print("Sleeping 60 seconds to allow MGM-FST communication to settle after disk copy deletion", flush=True)
    await asyncio.sleep(60)

    if stress_params.prequeue.enabled:
        cta_tools_cli.set_all_drives_down()
    else:
        cta_tools_cli.set_all_drives_up()

    timer_start = time.time()
    retrieve_future = eos_client.retrieve_async(
        eos_host=mgm_ip,
        dest_dir=archive_directory,
        num_dirs=stress_params.num_dirs,
        num_procs=stress_params.io_threads,
    )
    print("Retrieve process started")

    drives_up = not stress_params.prequeue.enabled
    stop_monitoring = asyncio.Event()

    async def monitor_retrieve_and_put_drives_up() -> None:
        nonlocal drives_up
        while not stop_monitoring.is_set():
            total_tape_only = 0
            for i in range(stress_params.num_dirs):
                total_tape_only += eos_mgm.num_files_on_tape_only(archive_directory / str(i))

            print(f"\t[retrieve monitor] {total_tape_only} files still on tape only", flush=True)

            if not drives_up:
                if total_tape_only >= stress_params.prequeue.num_files_to_put_drives_up:
                    print("\tThreshold reached — putting drives UP", flush=True)
                    cta_tools_cli.set_all_drives_up(wait=False)
                    drives_up = True
                elif time.time() - timer_start > stress_params.prequeue.timeout_to_put_drives_up_sec:
                    print("\tTimeout reached — putting drives UP", flush=True)
                    cta_tools_cli.set_all_drives_up(wait=False)
                    drives_up = True

            sleep_time = (
                stress_params.prequeue.check_interval_sec if not drives_up else stress_params.check_copy_interval_sec
            )
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(stop_monitoring.wait(), sleep_time)

    monitor_task = asyncio.create_task(monitor_retrieve_and_put_drives_up())
    try:
        exec_result = await retrieve_future
    finally:
        stop_monitoring.set()
        await monitor_task

    if stress_params.prequeue.enabled and not drives_up:
        print("\tDisregarding drive-up threshold — putting drives UP now")
        cta_tools_cli.set_all_drives_up(wait=False)

    if exec_result.stdout:
        print(f"Retrieve script output:\n{exec_result.stdout}")
    if not exec_result.success:
        print("Retrieve process failed")
        print(exec_result.stderr)


def test_wait_for_retrieval(eos_mgm: EosMgmHost, stress_params: StressParams, test_dir: Path) -> None:
    num_missing, loss_percent = eos_mgm.wait_for_retrieval_in_directory(
        archive_dir_path=test_dir,
        check_retrieve_interval_sec=stress_params.check_archive_interval_sec,
        max_no_progress_intervals=stress_params.max_no_progress_intervals,
    )
    print(f"Missing retrievals: {num_missing}")
    print(f"Loss: {loss_percent:.2f}%")

    # Same zero tolerance rationale as test_wait_for_archival above.
    assert num_missing == 0, (
        f"{num_missing} files were not retrieved despite every injected failure being "
        f"individually recoverable; see the module docstring for why this should be impossible"
    )


def test_verify_no_jobs_left_behind(scheduler_postgres: SchedulerPostgresHost) -> None:
    """The consistency proof this run exists for.

    Zero missing files already passed; the scheduler queues must agree:

    - Empty failed queues: no file ran out of its retry budget.
    - No row flagged IS_REPORTING: ResubmitInactiveReportingRoutine cleared what the killed
      report pod left behind instead of letting it rot.
    - Empty pending queues: nothing still waits for a mount.

    EOS sees a retrieved file before the scheduler finishes reporting it, and a resubmitted
    report can run as late as the recovery age. The check therefore polls within that window
    instead of sampling once.
    """
    checks = {
        "ARCHIVE_FAILED_QUEUE": "SELECT COUNT(*) FROM ARCHIVE_FAILED_QUEUE",
        "RETRIEVE_FAILED_QUEUE": "SELECT COUNT(*) FROM RETRIEVE_FAILED_QUEUE",
        "ARCHIVE_PENDING_QUEUE": "SELECT COUNT(*) FROM ARCHIVE_PENDING_QUEUE",
        "RETRIEVE_PENDING_QUEUE": "SELECT COUNT(*) FROM RETRIEVE_PENDING_QUEUE",
        "ARCHIVE_ACTIVE_QUEUE stuck IS_REPORTING": (
            "SELECT COUNT(*) FROM ARCHIVE_ACTIVE_QUEUE WHERE IS_REPORTING IS TRUE"
        ),
        "RETRIEVE_ACTIVE_QUEUE stuck IS_REPORTING": (
            "SELECT COUNT(*) FROM RETRIEVE_ACTIVE_QUEUE WHERE IS_REPORTING IS TRUE"
        ),
    }

    def read_counts() -> dict[str, int]:
        return {label: int(scheduler_postgres.run_sql(sql).strip()) for label, sql in checks.items()}

    counts = read_counts()
    with Timeout(RECOVERY_AGE_SEC + 2 * RECOVERY_POLL_SEC) as t:
        while any(counts.values()) and not t.expired:
            print(f"\tStill draining: { {k: v for k, v in counts.items() if v} }", flush=True)
            time.sleep(15)
            counts = read_counts()

    for label, count in counts.items():
        print(f"\t{label}: {count}")
    failures = [f"{label} has {count} row(s), expected 0" for label, count in counts.items() if count != 0]
    assert not failures, (
        "Leftover rows after the run; the recovery routines did not fully reclaim the injected "
        "failures:\n" + "\n".join(failures)
    )


def test_wait_for_dead_mount_heartbeat_cleanup(scheduler_postgres: SchedulerPostgresHost) -> None:
    """Every heartbeat row goes away once nothing mounts any more.

    A live mount retires its heartbeat when it drains cleanly. The mount the disruption killed
    cannot, so only the age-based janitor removes it, within RECOVERY_AGE_SEC plus one routine
    pass. A row that survives this window points at the inactive-mount cleanup, more precisely
    than the queue checks above.
    """
    timeout_secs = RECOVERY_AGE_SEC + 2 * RECOVERY_POLL_SEC
    sql = "SELECT COUNT(*) FROM MOUNT_QUEUE_LAST_FETCH"
    count = -1
    with Timeout(timeout_secs) as t:
        while not t.expired:
            count = int(scheduler_postgres.run_sql(sql).strip())
            if count == 0:
                print(f"MOUNT_QUEUE_LAST_FETCH drained within {timeout_secs}s")
                return
            time.sleep(10)
    pytest.fail(
        f"MOUNT_QUEUE_LAST_FETCH still has {count} row(s) after {timeout_secs}s; "
        f"the inactive-mount cleanup did not reclaim the disrupted mount in time"
    )
