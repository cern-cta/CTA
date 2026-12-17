# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the Kerberos authentication, with a KDC started for the tests."""

import os
import shutil
import socket
import subprocess
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from cta.sdk.client.admin_grpc import CtaClientGrpc
from cta.sdk.exceptions import BackendError

from .conftest import Frontend

_PATH = f"{os.environ.get('PATH', '')}:/usr/sbin"
_SERVICE = "cta/frontend.example.org@TEST.CTA"
_USER = "user@TEST.CTA"

pytestmark = pytest.mark.skipif(shutil.which("krb5kdc", path=_PATH) is None, reason="krb5-server is not installed")


def _run(*command: str) -> None:
    subprocess.run(command, env=os.environ | {"PATH": _PATH}, check=True, capture_output=True)  # noqa: S603 - fixed


@pytest.fixture(scope="module")
def realm(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Path]:
    """Start the KDC of a realm with a user and the service, and return its directory."""
    directory = tmp_path_factory.mktemp("krb5")
    with socket.create_server(("127.0.0.1", 0)) as free:
        port = free.getsockname()[1]
    (directory / "krb5.conf").write_text(f"""
[libdefaults]
  default_realm = TEST.CTA
  dns_lookup_kdc = false
  dns_lookup_realm = false
  rdns = false
[realms]
  TEST.CTA = {{
    kdc = 127.0.0.1:{port}
  }}
""")
    (directory / "kdc.conf").write_text(f"""
[kdcdefaults]
  kdc_listen = 127.0.0.1:{port}
  kdc_tcp_listen = 127.0.0.1:{port}
[realms]
  TEST.CTA = {{
    database_name = {directory}/principal
    key_stash_file = {directory}/stash
  }}
""")
    with pytest.MonkeyPatch.context() as environment:
        # A configuration set by the caller completes the one of the test
        config = [str(directory / "krb5.conf"), *filter(None, [os.environ.get("KRB5_CONFIG")])]
        environment.setenv("KRB5_CONFIG", ":".join(config))
        environment.setenv("KRB5_KDC_PROFILE", str(directory / "kdc.conf"))
        environment.setenv("KRB5CCNAME", f"FILE:{directory}/ccache")
        environment.setenv("KRB5_KTNAME", f"FILE:{directory}/service.keytab")
        _run("kdb5_util", "create", "-s", "-P", "master", "-r", "TEST.CTA")
        for principal, keytab in ((_SERVICE, "service"), (_USER, "user")):
            _run("kadmin.local", "-q", f"addprinc -randkey {principal}")
            _run("kadmin.local", "-q", f"ktadd -k {directory}/{keytab}.keytab {principal}")
        kdc = subprocess.Popen(["krb5kdc", "-n"], env=os.environ | {"PATH": _PATH}, stdout=subprocess.DEVNULL)  # noqa: S607
        try:
            _wait_for(port)
            _run("kinit", "-k", "-t", f"{directory}/user.keytab", _USER)
            yield directory
        finally:
            kdc.kill()
            kdc.wait()


def _wait_for(port: int) -> None:
    deadline = time.monotonic() + 10
    while True:
        try:
            socket.create_connection(("127.0.0.1", port)).close()
        except ConnectionRefusedError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.05)
        else:
            return


def _client(frontend: Frontend) -> CtaClientGrpc:
    return CtaClientGrpc(frontend.url, auth_method="kerberos", timeout=10)


@pytest.mark.usefixtures("realm")
def test_each_command_has_its_own_token(start_frontend: Callable[..., Frontend]):
    """The frontend accepts each token only once."""
    frontend = start_frontend("normal", "--kerberos", _SERVICE)
    client = _client(frontend)
    assert client.cta_version
    assert list(client.tape.list())
    assert list(client.tape.list())
    tokens = [call["authorization"] for call in frontend.calls]
    assert len(tokens) == len(set(tokens)) == 3
    assert all(token.startswith("Negotiate ") for token in tokens)


@pytest.mark.usefixtures("realm")
def test_frontend_must_prove_its_identity(start_frontend: Callable[..., Frontend]):
    frontend = start_frontend("impostor", "--kerberos", _SERVICE)
    with pytest.raises(BackendError, match="the frontend did not prove its identity"):
        _client(frontend).tape.list()
    assert frontend.calls == []


def test_missing_ticket(realm: Path, start_frontend: Callable[..., Frontend], monkeypatch: pytest.MonkeyPatch):
    """The ticket is the one at the time of the command: getting one is enough for the same client to work."""
    client = _client(start_frontend("normal", "--kerberos", _SERVICE))
    with monkeypatch.context() as environment:
        environment.setenv("KRB5CCNAME", f"FILE:{realm}/missing")
        with pytest.raises(BackendError, match=r"Kerberos.*missing"):
            client.tape.list()
    assert list(client.tape.list())


@pytest.mark.usefixtures("realm")
def test_unknown_service(start_frontend: Callable[..., Frontend]):
    frontend = start_frontend("normal", "--kerberos", "other/frontend.example.org@TEST.CTA")
    with pytest.raises(BackendError, match="not found in Kerberos database"):
        _client(frontend).tape.list()


def test_frontend_without_kerberos(frontend: Frontend):
    with pytest.raises(BackendError, match="the frontend does not support it"):
        _client(frontend).tape.list()
    assert frontend.calls == []


def test_frontend_with_kerberos_rejects_other_credentials(start_frontend: Callable[..., Frontend]):
    frontend = start_frontend("normal", "--kerberos", _SERVICE)
    with pytest.raises(BackendError, match="invalid Kerberos token"):
        frontend.client().tape.list()
