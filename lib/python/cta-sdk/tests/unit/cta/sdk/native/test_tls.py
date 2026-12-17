# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the TLS settings of the GRPC backend."""

from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cta.sdk.exceptions import BackendError

from .conftest import Frontend

_HOST = "frontend.example.org"


@pytest.fixture
def ca_file(tmp_path: Path) -> Path:
    """Create a CA, and the certificate it signed for the test frontend in `server.pem`."""

    def certificate(
        name: str, key: ec.EllipticCurvePrivateKey, ca_key: ec.EllipticCurvePrivateKey, *, is_ca: bool
    ) -> bytes:
        now = datetime.now(UTC)
        return (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, name)]))
            .issuer_name(x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "test CA")]))
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - timedelta(days=1))
            .not_valid_after(now + timedelta(days=1))
            .add_extension(x509.BasicConstraints(ca=is_ca, path_length=None), critical=True)
            .add_extension(x509.SubjectAlternativeName([x509.DNSName(_HOST)]), critical=False)
            .sign(ca_key, hashes.SHA256())
            .public_bytes(serialization.Encoding.PEM)
        )

    ca_key, server_key = (ec.generate_private_key(ec.SECP256R1()) for _ in range(2))
    ca_file = tmp_path / "ca.pem"
    ca_file.write_bytes(certificate("test CA", ca_key, ca_key, is_ca=True))
    private_key = server_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    (tmp_path / "server.pem").write_bytes(certificate(_HOST, server_key, ca_key, is_ca=False) + private_key)
    return ca_file


@pytest.fixture
def frontend(start_frontend: Callable[..., Frontend], ca_file: Path) -> Frontend:
    return start_frontend("normal", "--tls", str(ca_file.with_name("server.pem")))


def test_ca_file(frontend: Frontend, ca_file: Path):
    client = frontend.client(ca_cert_file=str(ca_file), server_name_override=_HOST)
    assert client.tape.get("I71007").vid == "I71007"


def test_system_certificates(frontend: Frontend, ca_file: Path, monkeypatch: pytest.MonkeyPatch):
    """The certificates of the system are trusted by default. `SSL_CERT_FILE` replaces them."""
    monkeypatch.setenv("SSL_CERT_FILE", str(ca_file))
    assert frontend.client(server_name_override=_HOST).tape.get("I71007").vid == "I71007"


def test_unknown_ca(frontend: Frontend):
    with pytest.raises(BackendError, match=r"cannot connect .*UnknownIssuer"):
        frontend.client(server_name_override=_HOST).tape.get("I71007")


def test_wrong_server_name(frontend: Frontend, ca_file: Path):
    with pytest.raises(BackendError, match=r"cannot connect .*not valid for"):
        frontend.client(ca_cert_file=str(ca_file)).tape.get("I71007")
