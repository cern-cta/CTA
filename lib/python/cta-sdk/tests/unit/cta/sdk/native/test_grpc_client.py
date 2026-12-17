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
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from cta.sdk.client.admin_grpc import CtaClientGrpc
from cta.sdk.daos.cta_admin import TapeDaoCtaAdmin, TapePoolDaoCtaAdmin
from cta.sdk.exceptions import BackendError, ResourceConflictError, ResourceNotFoundError, UserError
from cta.sdk.factory import get_cta_client
from cta.sdk.models import ComponentVersion, TapeState, VerificationStatus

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


@pytest.mark.parametrize(
    ("resource", "dao", "file"),
    [("tape", TapeDaoCtaAdmin, "tapes.jsonl"), ("tape_pool", TapePoolDaoCtaAdmin, "tape_pools.jsonl")],
)
def test_same_models_as_cta_admin(frontend: Frontend, resource: str, dao: type[Any], file: str):
    """Both backends convert the same records of the frontend into the same models."""
    records = [json.loads(line) for line in (DATA / file).read_text().splitlines()]
    wrapper = MagicMock()
    wrapper.iter.return_value = wrapper.list.return_value = records
    expected = list(dao(wrapper).list())
    assert len(expected) > 1
    assert list(getattr(frontend.client(), resource).list()) == expected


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
        ("http://host", {"timeout": 0}),
        ("http://host", {"timeout": float("nan")}),
        ("http://host", {"auth_method": "KRB5"}),
        ("http://host", {"jwt_token_file": None}),
    ],
)
def test_invalid_configuration(endpoint: str, kwargs: dict[str, Any]):
    arguments: dict[str, Any] = {"jwt_token_file": "token", **kwargs}
    with pytest.raises(ValueError):  # noqa: PT011 - each case has its own message
        CtaClientGrpc(endpoint, **arguments)


def test_resources_of_the_next_stages_are_not_implemented():
    client = CtaClientGrpc("http://host", jwt_token_file="token")  # noqa: S106 - a path
    with pytest.raises(NotImplementedError, match="drive"):
        _ = client.drive
