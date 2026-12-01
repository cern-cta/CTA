# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Keep keytab publication retryable without allowing other credential writers to overwrite Secrets."""

import base64
import io
import json
import runpy
import urllib.error
from email.message import Message
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, Mock

import pytest


@pytest.fixture
def publisher(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, Path, Mock]:
    module = runpy.run_path(
        str(Path(__file__).resolve().parents[1] / "orchestration/helm/ci-infra/scripts/create_k8s_secrets.py")
    )
    keytab = tmp_path / "service.keytab"
    keytab.write_bytes(b"test-keytab")
    original_open = Path.open

    def open_file(path: Path, *args: Any, **kwargs: Any) -> Any:
        if str(path) == "/var/run/secrets/kubernetes.io/serviceaccount/token":
            return io.StringIO("test-token")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", open_file)
    monkeypatch.setattr(module["ssl"], "create_default_context", Mock())
    send = Mock()
    monkeypatch.setattr(module["urllib"].request, "urlopen", send)
    return module["k8s_create_secret"], keytab, send


def test_keytab_retry_updates_existing_secret(publisher: tuple[Any, Path, Mock]) -> None:
    publish, keytab, send = publisher
    created = MagicMock(status=201)
    updated = MagicMock(status=200)
    send.side_effect = [created, urllib.error.HTTPError("", 409, "exists", Message(), None), updated]

    for _ in range(2):
        publish("test", "service-keytab", keytab, "https://kubernetes.test", update_existing=True)

    requests = [call.args[0] for call in send.call_args_list]
    assert [req.method for req in requests] == ["POST", "POST", "PATCH"]
    assert requests[2].full_url.endswith("/namespaces/test/secrets/service-keytab")
    assert requests[2].get_header("Content-type") == "application/merge-patch+json"
    assert json.loads(requests[2].data)["data"] == {"service.keytab": base64.b64encode(keytab.read_bytes()).decode()}


@pytest.mark.parametrize(("status", "update_existing"), [(409, False), (403, True)])
def test_publication_errors_do_not_overwrite(
    publisher: tuple[Any, Path, Mock], status: int, update_existing: bool
) -> None:
    publish, keytab, send = publisher
    send.side_effect = urllib.error.HTTPError("", status, "rejected", Message(), None)
    with pytest.raises(urllib.error.HTTPError) as error:
        publish("test", "service-keytab", keytab, "https://kubernetes.test", update_existing=update_existing)
    assert error.value.code == status
    assert send.call_count == 1
