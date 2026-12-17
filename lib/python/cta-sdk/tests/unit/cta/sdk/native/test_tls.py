# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the TLS settings of the GRPC backend."""

from collections.abc import Callable
from pathlib import Path

import pytest
from cta.sdk.exceptions import BackendError

from .conftest import HOST, Frontend


@pytest.fixture
def frontend(start_frontend: Callable[..., Frontend], ca_file: Path) -> Frontend:
    return start_frontend("normal", "--tls", str(ca_file.with_name("server.pem")))


def test_ca_file(frontend: Frontend, ca_file: Path):
    client = frontend.client(ca_cert_file=str(ca_file), server_name_override=HOST)
    assert client.tape.get("I71007").vid == "I71007"


def test_system_certificates(frontend: Frontend, ca_file: Path, monkeypatch: pytest.MonkeyPatch):
    """The certificates of the system are trusted by default. `SSL_CERT_FILE` replaces them."""
    monkeypatch.setenv("SSL_CERT_FILE", str(ca_file))
    assert frontend.client(server_name_override=HOST).tape.get("I71007").vid == "I71007"


def test_unknown_ca(frontend: Frontend):
    with pytest.raises(BackendError, match=r"cannot connect .*UnknownIssuer"):
        frontend.client(server_name_override=HOST).tape.get("I71007")


def test_wrong_server_name(frontend: Frontend, ca_file: Path):
    with pytest.raises(BackendError, match=r"cannot connect .*not valid for"):
        frontend.client(ca_cert_file=str(ca_file)).tape.get("I71007")
