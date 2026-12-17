# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the health check, against the test frontend."""

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from ipaddress import ip_address
from pathlib import Path

import pytest
from cta.sdk.exceptions import BackendError
from cta.sdk.health import check_health

from .conftest import HOST, Frontend

_ADDRESS = ip_address("127.0.0.1")


def _service(frontend: Frontend) -> str:
    """Return the URL of a name which does not resolve, with the port of the test frontend."""
    scheme, _, port = frontend.url.split(":")
    return f"{scheme}://{HOST}:{port}"


def test_serving(frontend: Frontend):
    service = _service(frontend)
    assert check_health(service, _ADDRESS) is True
    assert check_health(service, "127.0.0.1") is True
    assert {call["authority"] for call in frontend.calls} == {service.removeprefix("http://")}


def test_not_serving(start_frontend: Callable[..., Frontend]):
    assert check_health(_service(start_frontend("not-serving")), _ADDRESS) is False


def test_tls(start_frontend: Callable[..., Frontend], ca_file: Path):
    """The certificate is the one of the service, not of the address."""
    frontend = start_frontend("normal", "--tls", str(ca_file.with_name("server.pem")))
    service = _service(frontend)
    assert check_health(service, _ADDRESS, ca_cert_file=str(ca_file)) is True
    assert frontend.calls[0]["authority"] == service.removeprefix("https://")
    with pytest.raises(BackendError):
        check_health(service, _ADDRESS)
    with pytest.raises(BackendError):
        check_health(service.replace(HOST, "other.example.org"), _ADDRESS, ca_cert_file=str(ca_file))


def test_errors(start_frontend: Callable[..., Frontend]):
    with pytest.raises(BackendError, match="failure of the test frontend") as error:
        check_health(_service(start_frontend("api-error")), _ADDRESS)
    assert error.value.grpc_status == "UNKNOWN"
    with pytest.raises(BackendError, match="refused"):
        check_health("http://frontend.example.org:1", _ADDRESS)
    with pytest.raises(ValueError, match="endpoint"):
        check_health("frontend.example.org", _ADDRESS)
    with pytest.raises(ValueError, match="timeout"):
        check_health("http://frontend.example.org:1", _ADDRESS, timeout=0)


def test_checks_run_in_parallel(start_frontend: Callable[..., Frontend]):
    service = _service(start_frontend("hang"))

    def check(_: int) -> str | None:
        with pytest.raises(BackendError) as error:
            check_health(service, _ADDRESS, timeout=0.5)
        return error.value.grpc_status

    start = time.monotonic()
    with ThreadPoolExecutor(max_workers=8) as pool:
        assert set(pool.map(check, range(8))) == {"DEADLINE_EXCEEDED"}
    assert time.monotonic() - start < 2
