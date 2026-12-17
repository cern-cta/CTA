# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the messages logged by the native clients."""

import logging
import re
from collections.abc import Callable

import pytest
from cta.sdk.exceptions import UserError, WorkflowRpcError
from cta.sdk.models.workflow import Delete, FileInfo, Requester
from cta.sdk.workflow import WorkflowClient

from .conftest import Frontend

StartFrontend = Callable[..., Frontend]

_DELETE = Delete(FileInfo(archive_id=123, disk_file_id="42", path="/dummy/path"), Requester("someuser", "somegroup"))


@pytest.fixture
def debug(caplog: pytest.LogCaptureFixture) -> pytest.LogCaptureFixture:
    caplog.set_level(logging.DEBUG, "cta.sdk")
    return caplog


def test_unary_command(frontend: Frontend, debug: pytest.LogCaptureFixture):
    client = frontend.client()
    client.tape.delete("V1")
    client.tape.delete("V2")
    connection, sent, ended, *second = debug.messages
    assert connection == (
        f"Connecting to {frontend.url}/ [authentication: JWT token from {frontend.token_file}, "
        "CA certificates: those of the system, server name override: none]"
    )
    assert sent == 'Sending admin command: tape rm VID="V1"'
    assert re.fullmatch(r"Admin command tape rm ended after \S+s: OK", ended)
    assert len(second) == 2
    assert {(record.name, record.levelno) for record in debug.records} == {("cta.sdk", logging.DEBUG)}
    assert "test-token" not in debug.text


def test_listing(frontend: Frontend, debug: pytest.LogCaptureFixture):
    drives = list(frontend.client().drive.list())
    _, sent, ended = debug.messages
    assert sent.startswith("Sending admin command: drive ls")
    assert re.fullmatch(rf"Admin command drive ls ended after \S+s, {len(drives)} records: OK", ended)


def test_abandoned_listing(frontend: Frontend, debug: pytest.LogCaptureFixture):
    records = frontend.client().drive.list()
    next(iter(records))
    assert len(debug.messages) == 2
    del records
    assert debug.messages[2].endswith("1 records: interrupted by the client")


def test_long_list_is_truncated(frontend: Frontend, debug: pytest.LogCaptureFixture):
    list(frontend.client().tape.list(disk_file_ids=(str(i) for i in range(1000, 2000))))
    sent = debug.messages[1]
    assert '"1009"] (1000 in total)' in sent
    assert "1010" not in sent


def test_rejected_commands(start_frontend: StartFrontend, debug: pytest.LogCaptureFixture):
    client = start_frontend("user-error").client()
    with pytest.raises(UserError):
        client.tape.delete("V1")
    with pytest.raises(UserError):
        client.tape.list()
    for message in (debug.messages[2], debug.messages[4]):
        assert message.endswith(": InvalidArgument: rejected by the test frontend")


def test_workflow_event(frontend: Frontend, debug: pytest.LogCaptureFixture):
    WorkflowClient(frontend.url, disk_instance="ctaeos", jwt_token_file=str(frontend.token_file)).send(_DELETE)
    _, sent, ended = debug.messages
    assert sent.startswith("Sending workflow event: {")
    assert "/dummy/path" in sent
    assert re.match(r"Workflow event ended after \S+s: {.*RSP_SUCCESS", ended)
    assert "test-token" not in debug.text


def test_workflow_failure(start_frontend: StartFrontend, debug: pytest.LogCaptureFixture):
    frontend = start_frontend("api-error")
    client = WorkflowClient(frontend.url, disk_instance="ctaeos", jwt_token_file=str(frontend.token_file))
    with pytest.raises(WorkflowRpcError):
        client.send(_DELETE)
    assert re.match(r"Workflow event ended after \S+s: .*test frontend", debug.messages[-1])


def test_nothing_is_logged_by_default(frontend: Frontend, caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO)
    list(frontend.client().drive.list())
    assert caplog.messages == []
