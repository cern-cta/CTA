# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the workflow client, against the test frontend."""

import copy
import dataclasses
import logging
import pickle
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from cta.sdk.exceptions import WorkflowConfigError, WorkflowRpcError
from cta.sdk.models import Checksum, ChecksumAlgorithm, Owner
from cta.sdk.models.workflow import Archive, CancelRetrieve, Create, Delete, FileInfo, Requester, Retrieve
from cta.sdk.workflow import WorkflowClient, eos_test_urls

from .conftest import Frontend

_REQUESTER = Requester("someuser", "somegroup")
_FILE = FileInfo(
    archive_id=123,
    disk_file_id="42",
    path="/dummy/path",
    owner=Owner(1000, 1001),
    size=4096,
    checksums=[Checksum(ChecksumAlgorithm.ADLER32, "0a0b0c0d")],
    xattr={"key": "value"},
)
_DELETE = Delete(_FILE, _REQUESTER)


def _client(frontend: Frontend, **kwargs: Any) -> WorkflowClient:
    arguments: dict[str, Any] = {"disk_instance": "ctaeos", "jwt_token_file": str(frontend.token_file), **kwargs}
    return WorkflowClient(frontend.url, **arguments)


@pytest.mark.parametrize(
    ("event", "rpc", "event_type", "response"),
    [
        (Create(_FILE, "SC", _REQUESTER), "Create", "CREATE", {"archiveFileId": "4242"}),
        (Archive(_FILE, "SC", _REQUESTER), "Archive", "CLOSEW", {"requestObjectstoreId": "test-request"}),
        (Retrieve(_FILE, _REQUESTER, "root://dst"), "Retrieve", "PREPARE", {"requestObjectstoreId": "test-request"}),
        (CancelRetrieve(_FILE, _REQUESTER, "store-abc"), "CancelRetrieve", "ABORT_PREPARE", {}),
        (_DELETE, "Delete", "DELETE", {}),
    ],
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_events(frontend: Frontend, event: Any, rpc: str, event_type: str, response: dict[str, str]):
    client = _client(frontend)
    assert client.send(event).items() >= {"type": "RSP_SUCCESS", **response}.items()
    [call] = frontend.calls
    assert (call["rpc"], call["authorization"]) == (rpc, "Bearer test-token")
    assert call["notification"]["wf"]["event"] == event_type
    assert call["notification"] == client.request(event)["notification"]


def test_request():
    """It needs no connection."""
    client = WorkflowClient("http://host", disk_instance="ctaeos")
    event = Archive(
        _FILE,
        "SC",
        _REQUESTER,
        service_url="root://service",
        report_url="eosQuery://report",
        error_report_url="eosQuery://error",
    )
    assert client.request(event) == {
        "notification": {
            "wf": {
                "event": "CLOSEW",
                "instance": {"name": "ctaeos", "url": "root://service"},
                "requesterInstance": "cta-send-event",
                "verifyOnly": False,
                "vid": "",
            },
            "cli": {"user": {"username": "someuser", "groupname": "somegroup"}},
            "transport": {"dstUrl": "", "reportUrl": "eosQuery://report", "errorReportUrl": "eosQuery://error"},
            "file": {
                "archiveFileId": "123",
                "diskFileId": "42",
                "lpath": "/dummy/path",
                "owner": {"uid": 1000, "gid": 1001},
                "size": "4096",
                "storageClass": "SC",
                # least significant byte first
                "csb": {"cs": [{"type": "ADLER32", "value": "DQwLCg=="}]},
                "xattr": {"key": "value"},
                "mode": 0,
                "pid": "0",
                "requestObjectstoreId": "",
            },
        }
    }


def test_without_authentication(frontend: Frontend, tmp_path: Path, caplog: pytest.LogCaptureFixture):
    _client(frontend, jwt_token_file=None).send(_DELETE)
    assert caplog.text == ""
    empty = tmp_path / "empty"
    empty.write_text("\n")
    with caplog.at_level(logging.WARNING):
        _client(frontend, jwt_token_file=str(empty)).send(_DELETE)
    assert f"{empty} is empty" in caplog.text
    assert [call["authorization"] for call in frontend.calls] == [None, None]


def test_timeout(start_frontend: Callable[..., Frontend]):
    frontend = start_frontend("hang")
    with pytest.raises(WorkflowRpcError):
        _client(frontend, timeout=0.5).send(_DELETE)
    # in microseconds
    assert frontend.calls[0]["timeout"] == "500000u"


@pytest.mark.parametrize(
    ("scenario", "status", "message"),
    [("user-error", "ABORTED", "rejected by the test"), ("api-error", "UNKNOWN", "failure of the test")],
)
def test_errors(start_frontend: Callable[..., Frontend], scenario: str, status: str, message: str):
    with pytest.raises(WorkflowRpcError, match=message) as error:
        _client(start_frontend(scenario)).send(_DELETE)
    assert error.value.grpc_status == status


def test_connection_errors(tmp_path: Path):
    with pytest.raises(WorkflowRpcError, match="cannot connect"):
        WorkflowClient("http://127.0.0.1:1", disk_instance="ctaeos").send(_DELETE)
    client = WorkflowClient("http://127.0.0.1:1", disk_instance="ctaeos", jwt_token_file=str(tmp_path / "missing"))
    with pytest.raises(WorkflowRpcError, match="cannot read the JWT token file"):
        client.send(_DELETE)


@pytest.mark.parametrize(
    ("event", "message"),
    [
        (Archive(_FILE, "", _REQUESTER), "storage class"),
        (Retrieve(FileInfo(), _REQUESTER, "root://dst"), "archive file ID"),
        (CancelRetrieve(FileInfo(archive_id=0), _REQUESTER, "store-abc"), "archive file ID"),
        (Delete(FileInfo(), _REQUESTER), "archive file ID"),
    ],
)
def test_incomplete_events_are_not_sent(frontend: Frontend, event: Any, message: str):
    with pytest.raises(WorkflowConfigError, match=message):
        _client(frontend).send(event)
    assert frontend.calls == []


def test_not_an_event():
    client: Any = WorkflowClient("http://host", disk_instance="ctaeos")
    with pytest.raises(TypeError, match="expected a workflow event, not FileInfo"):
        client.send(_FILE)


def test_optional_attributes():
    first, second = FileInfo(), FileInfo()
    assert first == second == FileInfo(None, None, None, None, None, [], {})
    first.xattr["key"] = "value"
    first.checksums.append(Checksum(ChecksumAlgorithm.ADLER32, "00000000"))
    assert (second.xattr, second.checksums) == ({}, [])
    assert Retrieve(_FILE, _REQUESTER, "root://dst").verify_only is False
    with pytest.raises(TypeError, match="dst_url"):
        Retrieve(_FILE, _REQUESTER)  # pyright: ignore[reportCallIssue]

    @dataclasses.dataclass
    class Extended(FileInfo):
        note: str = "note"

    extended = Extended(archive_id=1)
    assert (extended.archive_id, extended.xattr, extended.note) == (1, {}, "note")


def test_events_can_be_copied():
    assert _DELETE == copy.deepcopy(_DELETE) == pickle.loads(pickle.dumps(_DELETE))  # noqa: S301


def test_eos_test_urls():
    urls = eos_test_urls("eos.example.org", FileInfo(archive_id=555, disk_file_id="42", path="/data/file"))
    report = (
        "mgm.pcmd=event&mgm.fid=0000002a&mgm.logid=cta&mgm.event=sync::{}&mgm.workflow=default"
        "&mgm.path=/dummy_path&mgm.ruid=0&mgm.rgid=0"
    )
    errors = "eosQuery://eos.example.org//eos/wfe/passwd?"
    assert dataclasses.asdict(urls) == {
        "service_url": "root://eos.example.org//data/file?eos.lfn=fxid:0000002a",
        "archive_report_url": f"eosQuery://eos.example.org?{report.format('archived')}&cta_archive_file_id=555",
        "archive_error_report_url": f"{errors}{report.format('archive_failed')}&cta_archive_file_id=555&mgm.errmsg=",
        "retrieve_dst_url": "root://eos.example.org//data/file?eos.lfn=fxid:0000002a&eos.ruid=0&eos.rgid=0"
        "&eos.injection=1&eos.workflow=retrieve_written&eos.space=default",
        "retrieve_error_report_url": f"{errors}{report.format('retrieve_failed')}&mgm.errmsg=",
    }
