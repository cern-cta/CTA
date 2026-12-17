# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the GRPC backend against the test frontend."""

import json
import os
import signal
import threading
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from cta.sdk.client.admin_grpc import CtaClientGrpc
from cta.sdk.daos import cta_admin
from cta.sdk.exceptions import BackendError, ResourceConflictError, ResourceNotFoundError, UserError
from cta.sdk.factory import get_cta_client
from cta.sdk.models import (
    ArchiveRouteType,
    ComponentVersion,
    FailedRequestSummary,
    LibraryState,
    RequestType,
    TapeState,
    VerificationStatus,
)

from .conftest import DATA, Frontend

StartFrontend = Callable[..., Frontend]


@contextmanager
def duration_below(seconds: float) -> Generator[None]:
    start = time.monotonic()
    yield
    assert time.monotonic() - start < seconds


def test_factory(frontend: Frontend):
    client = get_cta_client("GRPC", frontend.url, jwt_token_file=str(frontend.token_file))
    assert isinstance(client, CtaClientGrpc)
    assert len(list(client.tape_pool.list())) > 0


# The DAO of the CTA_ADMIN backend and the sample of the records of each resource
_RESOURCES = {
    "activity_mount_rule": (cta_admin.ActivityMountRuleDaoCtaAdmin, "activity_mount_rules.jsonl"),
    "admin_user": (cta_admin.AdminUserDaoCtaAdmin, "admin_users.jsonl"),
    "archive_route": (cta_admin.ArchiveRouteDaoCtaAdmin, "archive_routes.jsonl"),
    "disk_instance": (cta_admin.DiskInstanceDaoCtaAdmin, "disk_instances.jsonl"),
    "disk_instance_space": (cta_admin.DiskInstanceSpaceDaoCtaAdmin, "disk_instance_spaces.jsonl"),
    "disk_system": (cta_admin.DiskSystemDaoCtaAdmin, "disk_systems.jsonl"),
    "drive": (cta_admin.DriveDaoCtaAdmin, "drives.jsonl"),
    "failed_request": (cta_admin.FailedRequestDaoCtaAdmin, "failed_requests.jsonl"),
    "group_mount_rule": (cta_admin.GroupMountRuleDaoCtaAdmin, "group_mount_rules.jsonl"),
    "logical_library": (cta_admin.LogicalLibraryDaoCtaAdmin, "logical_libraries.jsonl"),
    "media_type": (cta_admin.MediaTypeDaoCtaAdmin, "media_types.jsonl"),
    "mount_policy": (cta_admin.MountPolicyDaoCtaAdmin, "mount_policies.jsonl"),
    "physical_library": (cta_admin.PhysicalLibraryDaoCtaAdmin, "physical_libraries.jsonl"),
    "queue": (cta_admin.QueueDaoCtaAdmin, "requests.jsonl"),
    "recycle_bin_tape_file": (cta_admin.RecycleBinTapeFileDaoCtaAdmin, "recycle_bin_tape_files.jsonl"),
    "repack_queue": (cta_admin.RepackQueueDaoCtaAdmin, "repacks.jsonl"),
    "storage_class": (cta_admin.StorageClassDaoCtaAdmin, "storage_classes.jsonl"),
    "tape": (cta_admin.TapeDaoCtaAdmin, "tapes.jsonl"),
    "tape_file": (cta_admin.TapeFileDaoCtaAdmin, "tape_files.jsonl"),
    "tape_pool": (cta_admin.TapePoolDaoCtaAdmin, "tape_pools.jsonl"),
    "user_mount_rule": (cta_admin.UserMountRuleDaoCtaAdmin, "user_mount_rules.jsonl"),
    "virtual_organization": (cta_admin.VirtualOrganizationDaoCtaAdmin, "virtual_organizations.jsonl"),
}


@pytest.mark.parametrize("resource", _RESOURCES)
def test_same_models_as_cta_admin(frontend: Frontend, resource: str):
    """Both backends convert the same records of the frontend into the same models."""
    dao, file = _RESOURCES[resource]
    records = [json.loads(line) for line in (DATA / file).read_text().splitlines()]
    wrapper = MagicMock()
    for method in (wrapper.iter, wrapper.list, wrapper.iter_per_disk_file_id):
        method.return_value = records
    wrapper.run_streaming_command.return_value = [json.dumps(record) for record in records]
    expected = list(dao(wrapper).list())
    assert len(expected) > 1
    models = list(getattr(frontend.client(), resource).list())
    assert models == expected
    assert [model.key() for model in models] == [model.key() for model in expected]


def test_get(frontend: Frontend):
    client = frontend.client()
    assert client.tape.get("I71007").vid == "I71007"
    [call] = frontend.calls
    assert call["rpc"] == "GenericAdminStream"
    assert call["authorization"] == "Bearer test-token"
    assert call["options"] == {"VID": "I71007"}


def test_version(frontend: Frontend):
    version = frontend.client().cta_version
    assert version.server_version == ComponentVersion("6.1-1", "v1.33")
    assert version.instance_name == "cta-test"


def test_tape_filters(frontend: Frontend):
    list(
        frontend.client().tape.list(
            media_type_name="LTO8", full=True, state=TapeState.ACTIVE, disk_file_ids=(str(i) for i in (1, 2))
        )
    )
    options = frontend.calls[0]["options"]
    assert options["MEDIA_TYPE"] == "LTO8"
    assert options["FULL"] is True
    assert options["STATE"] == "ACTIVE"
    assert options["FILE_ID"] == ["1", "2"]


def test_tape_commands(frontend: Frontend):
    tapes = frontend.client().tape
    tapes.create(
        "V1", media_type_name="LTO8", vendor="IBM", logical_library_name="ll", tape_pool_name="tp", comment="new"
    )
    tapes.update("V1", verification_status=VerificationStatus(datetime(2025, 1, 1, tzinfo=UTC), "finished", 3, 2, 1))
    tapes.change_state("V1", state=TapeState.DISABLED, reason="broken")
    tapes.reclaim("V1")
    tapes.delete("V1")

    calls = frontend.calls
    assert [call["command"].get("subcmd") for call in calls] == [
        "SUBCMD_ADD",
        "SUBCMD_CH",
        "SUBCMD_CH",
        "SUBCMD_RECLAIM",
        "SUBCMD_RM",
    ]
    assert {call["rpc"] for call in calls} == {"Admin"}
    assert all(call["options"]["VID"] == "V1" for call in calls)
    assert '"files_submitted":3' in calls[1]["options"]["VERIFICATION_STATUS"]
    assert calls[2]["options"]["STATE"] == "DISABLED"
    assert calls[2]["options"]["REASON"] == "broken"


def test_tape_pool_commands(frontend: Frontend):
    pools = frontend.client().tape_pool
    pools.create("tp", virtual_organization_name="vo", supply_tape_pool_names={"supply"}, comment="new")
    pools.update("tp", min_writable_tape_count=3)
    pools.set_encryption_key_name("tp", encryption_key_name="key")
    pools.remove_encryption("tp")
    pools.delete("tp")
    assert [call["command"].get("subcmd") for call in frontend.calls] == [
        "SUBCMD_ADD",
        "SUBCMD_CH",
        "SUBCMD_CH",
        "SUBCMD_CH",
        "SUBCMD_RM",
    ]
    assert frontend.calls[0]["options"]["SUPPLY"] == "supply"


_FILE_IDS = [(4303580667,), ("4296353178", "eosctapublicpps")]


@pytest.mark.parametrize("file_id", _FILE_IDS)
def test_tape_files(frontend: Frontend, file_id: tuple[Any, ...]):
    files = frontend.client().tape_file
    copies = files.get_all_copies(*file_id)
    assert isinstance(copies, tuple)
    assert [copy.tape_file.vid for copy in copies] == ["I72052", "I72000"]
    assert files.get(*file_id, vid="I72000") == copies[1]
    files.delete(*file_id, vid="I72000", reason="test")
    options = frontend.calls[-1]["options"]
    assert (options["VID"], options["REASON"]) == ("I72000", "test")
    with pytest.raises(ResourceNotFoundError):
        files.get(*file_id, vid="MISSING")


@pytest.mark.parametrize("file_id", [(4302486079,), ("4301523000", "eosctaatlaspps")])
def test_recycle_bin_tape_files(frontend: Frontend, file_id: tuple[Any, ...]):
    files = frontend.client().recycle_bin_tape_file
    copies = files.get_all_copies(*file_id)
    assert {copy.file.tape_file.vid for copy in copies} == {"L85033"}
    assert copies[0].file.archive_file.archive_id == 4302486079
    assert isinstance(files.restore(copies[0].file), str)
    call = frontend.calls[-1]
    assert call["command"]["subcmd"] == "SUBCMD_RESTORE"
    assert call["options"]["VID"] == "L85033"
    assert call["options"]["DISK_FILE_ID"] == "4301523000"


@pytest.mark.parametrize("file_id", [(), ("4296353178",), (1, 2), (-1,), (1, "a", "b")])
def test_invalid_file_ids(frontend: Frontend, file_id: tuple[Any, ...]):
    client: Any = frontend.client()
    for dao in (client.tape_file, client.recycle_bin_tape_file):
        with pytest.raises(TypeError, match="archive file ID"):
            dao.get_all_copies(*file_id)
    assert frontend.calls == []


def test_several_disk_file_ids(frontend: Frontend):
    files = frontend.client().tape_file
    found = list(files.list(disk_file_ids=iter(["4296353178", "4296353190"]), disk_instance_name="eosctapublicpps"))
    assert {file.disk_file.id for file in found} == {"4296353178", "4296353190"}


@pytest.mark.parametrize("time", [1679864202, datetime.fromtimestamp(1679864202, tz=UTC)])
def test_deletion_times(frontend: Frontend, time: datetime | int):
    list(frontend.client().recycle_bin_tape_file.list(min_deletion_time=time, max_deletion_time=time))
    values = [value for key, value in frontend.calls[0]["options"].items() if "TIME" in key]
    assert [int(value) for value in values] == [1679864202, 1679864202]


def test_naive_time_is_local(frontend: Frontend):
    """As in the CTA_ADMIN backend."""
    time = datetime(2026, 1, 1)
    list(frontend.client().recycle_bin_tape_file.list(min_deletion_time=time))
    [value] = [value for key, value in frontend.calls[0]["options"].items() if "TIME" in key]
    assert int(value) == int(time.timestamp())


def test_failed_request_summary(frontend: Frontend):
    assert frontend.client().failed_request.summary() == [
        FailedRequestSummary(RequestType.ARCHIVE, 2, 20, "test"),
        FailedRequestSummary(RequestType.RETRIEVE, 1, 10, "test"),
    ]


def test_queue_summary(frontend: Frontend):
    queues = frontend.client().queue
    summaries = queues.summary(list(queues.list()), "tape_pool_name", "queued_file_count")
    assert [(summary.group_value, summary.queued_file_count) for summary in summaries] == [
        ("backup_HDFS", 11),
        ("vo_AMS", 14),
    ]
    assert list(queues.list(request_type=RequestType.RETRIEVE)) == []


@pytest.mark.parametrize("duration", [30, timedelta(seconds=30)])
def test_durations(frontend: Frontend, duration: timedelta | int):
    spaces = frontend.client().disk_instance_space
    spaces.create("space", "instance", free_space_url="url", refresh_interval=duration, comment="new")
    spaces.create("space", "instance", free_space_url="url", comment="new")
    intervals = [int(call["options"]["REFRESH_INTERVAL"]) for call in frontend.calls]
    assert intervals == [30, 10]


def test_enum_arguments(frontend: Frontend):
    client = frontend.client()
    client.logical_library.create("ll", physical_library_name="pl", state=LibraryState.DISABLED, comment="new")
    client.logical_library.create("ll", physical_library_name="pl", comment="new")
    client.archive_route.create("sc", 1, ArchiveRouteType.DEFAULT, tape_pool_name="tp", comment="new")
    disabled, default, route = (call["options"] for call in frontend.calls)
    assert disabled != default
    assert route["ARCHIVE_ROUTE_TYPE"] == "DEFAULT"


def test_wrong_argument_types(frontend: Frontend):
    client: Any = frontend.client()
    with pytest.raises(TypeError, match="expected a TapeState"):
        client.tape.change_state("V1", state="DISABLED", reason="")
    with pytest.raises(TypeError):
        client.tape.list(disk_file_ids=[1])
    assert frontend.calls == []


def test_not_found(frontend: Frontend):
    with pytest.raises(ResourceNotFoundError) as error:
        frontend.client().tape.get("MISSING")
    assert "MISSING" in str(error.value)


def test_conflict(start_frontend: StartFrontend):
    with pytest.raises(ResourceConflictError):
        start_frontend("unfiltered").client().tape.get("I71007")


def _delete(client: CtaClientGrpc) -> None:
    client.tape.delete("V1")


def _list(client: CtaClientGrpc) -> None:
    client.tape.list()


@pytest.mark.parametrize("call", [_delete, _list])
def test_user_error(start_frontend: StartFrontend, call: Callable[[CtaClientGrpc], None]):
    with pytest.raises(UserError) as error:
        call(start_frontend("user-error").client())
    assert error.value.error == "rejected by the test frontend"
    assert error.value.grpc_status == "INVALID_ARGUMENT"
    assert error.value.return_code == 2


def test_api_error(start_frontend: StartFrontend):
    with pytest.raises(BackendError, match="failure of the test frontend") as error:
        start_frontend("api-error").client().tape.delete("V1")
    assert not isinstance(error.value, UserError)
    assert error.value.grpc_status == "UNKNOWN"


def test_failure_during_a_listing(start_frontend: StartFrontend):
    tapes = start_frontend("failing-stream").client().tape.list()
    next(tapes)
    with pytest.raises(BackendError, match="failure of the test frontend"):
        next(tapes)
    assert next(tapes, None) is None


def test_timeout_of_a_command(start_frontend: StartFrontend):
    client = start_frontend("hang").client(timeout=0.3)
    for call in (lambda: client.tape.delete("V1"), client.tape.list, lambda: client.cta_version):
        with duration_below(3), pytest.raises(BackendError, match=r"after 300ms") as error:
            call()
        assert error.value.grpc_status == "DEADLINE_EXCEEDED"


def test_timeout_during_a_listing(start_frontend: StartFrontend):
    tapes = start_frontend("hanging-stream").client(timeout=0.3).tape.list()
    next(tapes)
    with duration_below(3), pytest.raises(BackendError) as error:
        next(tapes)
    assert error.value.grpc_status == "DEADLINE_EXCEEDED"


def test_timeout_is_not_the_one_of_the_whole_listing(start_frontend: StartFrontend):
    """The records come every 300 ms, and the last one long after the timeout."""
    start = time.monotonic()
    tapes = list(start_frontend("slow-stream").client(timeout=0.8).tape.list())
    assert len(tapes) > 2
    assert time.monotonic() - start > 0.6


def test_timeout_does_not_count_the_time_of_the_caller(frontend: Frontend):
    tapes = frontend.client(timeout=0.2).tape.list()
    next(tapes)
    time.sleep(0.5)
    assert len(list(tapes)) > 1


@contextmanager
def ctrl_c_after(seconds: float) -> Generator[None]:
    timer = threading.Timer(seconds, os.kill, (os.getpid(), signal.SIGINT))
    timer.start()
    yield
    timer.join()


def test_ctrl_c_during_a_command(start_frontend: StartFrontend):
    client = start_frontend("hang").client()
    with duration_below(3), pytest.raises(KeyboardInterrupt), ctrl_c_after(0.3):
        client.tape.delete("V1")


def test_ctrl_c_during_a_listing(start_frontend: StartFrontend):
    tapes = start_frontend("hanging-stream").client().tape.list()
    next(tapes)
    with duration_below(3), pytest.raises(KeyboardInterrupt), ctrl_c_after(0.3):
        next(tapes)


def test_other_threads_run_during_a_command(start_frontend: StartFrontend):
    client = start_frontend("hang").client(timeout=0.5)

    def delete() -> None:
        with pytest.raises(BackendError):
            client.tape.delete("V1")

    thread = threading.Thread(target=delete)
    thread.start()
    iterations = 0
    while thread.is_alive():
        time.sleep(0.01)
        iterations += 1
    assert iterations > 10


@pytest.mark.filterwarnings("ignore:.*fork.*:DeprecationWarning")
def test_fork(frontend: Frontend):
    """A forked process has to connect again: it does not have the threads of its parent."""
    client = frontend.client(timeout=5)
    expected = client.tape.get("I71007")
    listing = client.tape.list()
    pid = os.fork()
    if pid == 0:
        status = 1
        try:
            assert client.tape.get("I71007") == expected
            with pytest.raises(RuntimeError, match="forked process"):
                next(listing)
            status = 0
        finally:
            os._exit(status)
    assert os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]) == 0
    assert len(list(listing)) > 1


def test_endpoint_without_scheme_uses_tls(tmp_path: Path):
    (tmp_path / "token").write_text("token")
    client = CtaClientGrpc("127.0.0.1:1", jwt_token_file=str(tmp_path / "token"))
    with pytest.raises(BackendError, match=r"cannot connect to https://127\.0\.0\.1:1"):
        client.tape.list()


def test_connection_is_lazy_and_reports_why_it_fails(tmp_path: Path):
    token = tmp_path / "token"
    client = CtaClientGrpc("http://127.0.0.1:1", jwt_token_file=str(token))
    with pytest.raises(BackendError, match=r"cannot read the JWT token file .*token"):
        client.tape.list()
    token.write_text("secret-token")
    with pytest.raises(BackendError, match=r"cannot connect to http://127.0.0.1:1.*refused") as error:
        client.tape.list()
    assert "secret-token" not in str(error.value)


@pytest.mark.parametrize(
    ("endpoint", "kwargs"),
    [
        ("not a url", {}),
        ("ftp://host", {}),
        ("", {}),
        ("http://host", {"timeout": 0}),
        ("http://host", {"timeout": float("nan")}),
        ("http://host", {"auth_method": "krb5"}),
        ("http://host", {"jwt_token_file": None}),
        ("http://host", {"auth_method": "kerberos"}),
    ],
)
def test_invalid_configuration(endpoint: str, kwargs: dict[str, Any]):
    arguments: dict[str, Any] = {"jwt_token_file": "token", **kwargs}
    with pytest.raises(ValueError):  # noqa: PT011 - each case has its own message
        CtaClientGrpc(endpoint, **arguments)
