# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner, Result
from cta.cli.commands import workflow as workflow_module
from cta.cli.config import AppConfig, WorkflowConfig
from cta.cli.context import AppContext
from cta.cli.main import run as cli_run
from cta.sdk.client.protocol import CtaClient
from cta.sdk.exceptions import WorkflowConfigError, WorkflowRpcError
from cta.sdk.models import Checksum, ChecksumAlgorithm, Owner
from cta.sdk.models.workflow import Archive, CancelRetrieve, Create, Delete, FileInfo, Requester, Retrieve
from cta.sdk.workflow import WorkflowClient, eos_test_urls

_REQUESTER = Requester("someuser", "somegroup")
_FILE = ["--archive-id", "777", "--id", "99", "--path", "/to/file", "--size", "42"]
_FILE_INFO = FileInfo(archive_id=777, disk_file_id="99", path="/to/file", size=42)


class _FakeClient:
    """Keeps the events instead of sending them."""

    def __init__(self) -> None:
        self.events: list[Any] = []
        self.error: Exception | None = None
        self._client = WorkflowClient("http://host", disk_instance="ctaeos")

    def request(self, event: Any) -> dict[str, Any]:
        return self._client.request(event)

    def send(self, event: Any) -> dict[str, Any]:
        self.events.append(event)
        if self.error:
            raise self.error
        return {"type": "RSP_SUCCESS", "archiveFileId": "4242"}


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> _FakeClient:
    client = _FakeClient()

    def connect(_: WorkflowConfig) -> _FakeClient:
        return client

    monkeypatch.setattr(workflow_module, "_client", connect)
    return client


def _run(*args: str, options: tuple[str, ...] = (), **config: Any) -> Result:
    app_config = AppConfig(workflow=WorkflowConfig(disk_endpoint="eos.example"))
    for key, value in config.items():
        setattr(app_config.display, key, value)
    obj = AppContext(config=app_config, cta_client=MagicMock(spec=CtaClient))
    command = ["--user", "someuser", "--group", "somegroup", *options, *args]
    return CliRunner().invoke(workflow_module.workflow, command, obj=obj)


def test_create(client: _FakeClient):
    result = _run("create", "--storage-class", "SC", *_FILE, "--uid", "1000", "--checksum", "0a0b0c0d")
    assert result.exit_code == 0, result.output
    assert "WFE event CREATE submitted for /to/file (777)" in result.output
    assert "4242" in result.output
    file = FileInfo(
        archive_id=777,
        disk_file_id="99",
        path="/to/file",
        size=42,
        owner=Owner(1000, 0),
        checksums=[Checksum(ChecksumAlgorithm.ADLER32, "0a0b0c0d")],
    )
    assert client.events == [Create(file, "SC", _REQUESTER)]


def test_file_info_from_eos(client: _FakeClient, tmp_path: Path):
    description = {
        "id": 42,
        "path": "/eos/file",
        "uid": 1000,
        "gid": 1001,
        "size": 4096,
        "checksumtype": "adler",
        "checksumvalue": "0a0b0c0d",
        "xattr": {"sys.archive.file_id": "123"},
        "unknown": 1,
    }
    file = tmp_path / "file.json"
    file.write_text(json.dumps(description))
    result = _run("delete", "--file-info", str(file))
    assert result.exit_code == 0, result.output
    expected = FileInfo(
        archive_id=123,
        disk_file_id="42",
        path="/eos/file",
        owner=Owner(1000, 1001),
        size=4096,
        checksums=[Checksum(ChecksumAlgorithm.ADLER32, "0a0b0c0d")],
        xattr={"sys.archive.file_id": "123"},
    )
    assert client.events == [Delete(expected, _REQUESTER)]


def test_archive(client: _FakeClient):
    assert _run("archive", "--storage-class", "SC", "--service-url", "root://service", *_FILE).exit_code == 0
    assert client.events == [Archive(_FILE_INFO, "SC", _REQUESTER, service_url="root://service")]


def test_archive_with_the_urls_of_the_disk_buffer(client: _FakeClient):
    options = ("--disk-buffer-mode", "eos-test")
    assert _run("archive", "--storage-class", "SC", *_FILE, options=options).exit_code == 0
    urls = eos_test_urls("eos.example", _FILE_INFO)
    assert client.events == [
        Archive(
            _FILE_INFO,
            "SC",
            _REQUESTER,
            service_url=urls.service_url,
            report_url=urls.archive_report_url,
            error_report_url=urls.archive_error_report_url,
        )
    ]


def test_prepare(client: _FakeClient):
    arguments = ("--vid", "volume-001", "--verify-only", "--service-url", "root://service", *_FILE)
    result = _run("prepare", *arguments, options=("--disk-buffer-mode", "eos-test"))
    assert result.exit_code == 0, result.output
    urls = eos_test_urls("eos.example", _FILE_INFO)
    assert client.events == [
        Retrieve(
            _FILE_INFO,
            _REQUESTER,
            urls.retrieve_dst_url,
            vid="volume-001",
            verify_only=True,
            service_url="root://service",
            error_report_url=urls.retrieve_error_report_url,
        )
    ]


def test_prepare_missing_dst(client: _FakeClient):
    result = _run("prepare", *_FILE)
    assert isinstance(result.exception, WorkflowConfigError)
    assert "Destination URL for prepare event" in str(result.exception)
    assert client.events == []


def test_abort_prepare(client: _FakeClient):
    assert _run("abort-prepare", "--archive-id", "901", "--object-store-id", "store-abc").exit_code == 0
    assert client.events == [CancelRetrieve(FileInfo(archive_id=901), _REQUESTER, "store-abc")]


def test_json_output(client: _FakeClient):
    result = _run("delete", *_FILE, format="json")
    assert json.loads(result.output) == {"type": "RSP_SUCCESS", "archiveFileId": "4242"}


def test_raw_output(client: _FakeClient):
    assert _run("delete", *_FILE, format="raw").output == "{'type': 'RSP_SUCCESS', 'archiveFileId': '4242'}\n"


def test_request_is_shown_even_if_it_fails(client: _FakeClient):
    client.error = WorkflowRpcError("rpc failure")
    result = _run("delete", *_FILE, options=("--show-request",), format="json")
    assert result.exception is client.error
    assert json.loads(result.output)["notification"]["wf"]["event"] == "DELETE"


def test_client_settings(monkeypatch: pytest.MonkeyPatch):
    native = MagicMock()
    monkeypatch.setattr(workflow_module, "WorkflowClient", native)
    settings: dict[str, Any] = {"jwt_token_file": Path("/token"), "ca_cert_file": Path("/ca.pem"), "timeout": 42}
    expected = {
        "disk_instance": "ctaeos",
        "jwt_token_file": "/token",
        "ca_cert_file": None,
        "server_name_override": None,
        "timeout": 42,
    }

    workflow_module._client(WorkflowConfig(**settings))  # pyright: ignore[reportPrivateUsage]
    native.assert_called_once_with("https://localhost:10956", **expected)

    native.reset_mock()
    config = WorkflowConfig(frontend_endpoint="http://host:1", verify_cert=False, **settings)
    workflow_module._client(config)  # pyright: ignore[reportPrivateUsage]
    native.assert_called_once_with("http://host:1", **{**expected, "ca_cert_file": "/ca.pem"})


@pytest.mark.parametrize(
    "config",
    [WorkflowConfig(verify_cert=False), WorkflowConfig(timeout=0), WorkflowConfig(frontend_endpoint="ftp://h")],
)
def test_invalid_settings(config: WorkflowConfig):
    with pytest.raises(WorkflowConfigError):
        workflow_module._client(config)  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(("error", "code"), [(WorkflowRpcError("failure"), 2), (WorkflowConfigError("failure"), 3)])
def test_exit_codes(monkeypatch: pytest.MonkeyPatch, error: Exception, code: int):
    import cta.cli.main as main_mod

    def fake_main(args: list[str] | None = None, standalone_mode: bool = False):
        raise error

    monkeypatch.setattr(main_mod.cta, "main", fake_main)

    with pytest.raises(SystemExit) as excinfo:
        cli_run(["--help"])

    assert excinfo.value.code == code
