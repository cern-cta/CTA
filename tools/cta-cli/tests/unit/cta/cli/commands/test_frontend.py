# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from ipaddress import IPv4Address, IPv6Address, ip_address
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from click.testing import CliRunner, Result
from cta.cli.commands import frontend as frontend_module
from cta.cli.config import AppConfig
from cta.cli.context import AppContext
from cta.cli.models.frontend import ResolvedService, Service
from cta.sdk.client.protocol import CtaClient
from cta.sdk.exceptions import BackendError

_SERVICE = "https://frontend.example.org:10956"


@pytest.fixture
def checks(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, str, dict[str, Any]]]:
    """Give three addresses to the service: one serving, one not serving and one unreachable."""
    addresses = [ip_address("192.0.2.1"), ip_address("192.0.2.2"), ip_address("2001:db8::1")]
    checks: list[tuple[str, str, dict[str, Any]]] = []

    def resolve(service: Service, families: list[str]) -> ResolvedService:
        return ResolvedService(service, addresses)

    def check(service: str, address: IPv4Address | IPv6Address, **kwargs: Any) -> bool:
        checks.append((service, str(address), kwargs))
        if address.version == 6:
            raise BackendError("unreachable")
        return address == addresses[0]

    def reverse_lookup(_: IPv4Address | IPv6Address) -> str:
        return "host"

    monkeypatch.setattr(frontend_module, "resolve_dns", resolve)
    monkeypatch.setattr(frontend_module, "check_health", check)
    monkeypatch.setattr(frontend_module, "dns_reverse_lookup", reverse_lookup)
    return checks


def _run(ca_file: Path, *args: str) -> Result:
    config = AppConfig()
    config.display.format = "json"
    obj = AppContext(config=config, cta_client=MagicMock(spec=CtaClient))
    command = ["health-check", "frontend.example.org", "--tls-ca-cert", str(ca_file), *args]
    return CliRunner().invoke(frontend_module.frontend, command, obj=obj)


def test_probes(checks: list[tuple[str, str, dict[str, Any]]], tmp_path: Path):
    ca_file = tmp_path / "ca.pem"
    ca_file.touch()
    result = _run(ca_file, "--timeout", "1.5", "-c", "probe")
    assert result.exit_code == 0, result.output
    # One JSON object per probe
    probes = json.loads(f"[{result.output.replace('}\n{', '},{')}]")
    assert [probe["up"] for probe in probes] == [True, False, False]
    arguments = {"ca_cert_file": str(ca_file), "timeout": 1.5}
    addresses = ("192.0.2.1", "192.0.2.2", "2001:db8::1")
    assert sorted(checks, key=lambda check: check[1]) == [(_SERVICE, address, arguments) for address in addresses]


def test_metrics(checks: list[tuple[str, str, dict[str, Any]]], tmp_path: Path):
    ca_file = tmp_path / "ca.pem"
    ca_file.touch()
    result = _run(ca_file, "-c", "prom-metrics")
    assert result.exit_code == 0, result.output
    up = [line for line in result.output.splitlines() if line.startswith("ctaops_frontend_backends_up{")]
    assert sorted(line.rsplit(" ", 1)[1] for line in up) == ["0", "1", "1"]


def test_missing_ca_file(checks: list[tuple[str, str, dict[str, Any]]], tmp_path: Path):
    result = _run(tmp_path / "missing.pem")
    assert result.exit_code == 2
    assert "--tls-ca-cert" in result.output
    assert checks == []
