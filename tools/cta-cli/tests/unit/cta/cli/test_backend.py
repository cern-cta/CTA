# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the selection and the configuration of the backend."""

import importlib.resources
import logging
from pathlib import Path

import click
import pytest
from cta.cli.config import AppConfig
from cta.cli.context import AppContext
from cta.cli.main import cta, run
from cta.common.config import CtaConfigLoader
from cta.sdk.client.admin_grpc import CtaClientGrpc
from cta.sdk.client.cta_admin import CtaClientCtaAdmin


def _context(tmp_path: Path, toml: str) -> AppContext:
    file = tmp_path / "cta-cli.toml"
    file.write_text(toml)
    return AppContext(CtaConfigLoader(AppConfig).load_from_toml(file).get_safe_config())


def test_grpc_is_the_default(tmp_path: Path):
    context = _context(tmp_path, '[backends.GRPC]\nendpoint = "host:1"\nauth_method = "kerberos"\n')
    assert isinstance(context.cta_client, CtaClientGrpc)
    assert context.cta_client is context.cta_client


def test_example_configuration():
    with importlib.resources.path("cta.cli", "cta-cli.example.toml") as file:
        config = CtaConfigLoader(AppConfig).load_from_toml(file).get_safe_config()
    assert isinstance(AppContext(config).cta_client, CtaClientGrpc)


@pytest.mark.parametrize(
    "toml",
    [
        "",
        # It used to be enough to select cta-admin
        '[backends.CTA_ADMIN]\nexec_path = "/usr/bin/cta-admin"\n',
    ],
)
def test_missing_endpoint_tells_what_to_configure(tmp_path: Path, toml: str):
    context = _context(tmp_path, toml)
    with pytest.raises(click.ClickException, match=r'\[backends\.GRPC\].*backend = "CTA_ADMIN"'):
        _ = context.cta_client


def test_invalid_settings(tmp_path: Path):
    context = _context(tmp_path, '[backends.GRPC]\nendpoint = "host:1"\n')
    with pytest.raises(click.ClickException, match=r"\[backends\.GRPC\].*jwt_token_file"):
        _ = context.cta_client


def test_cta_admin_is_deprecated(tmp_path: Path, caplog: pytest.LogCaptureFixture):
    context = _context(tmp_path, 'backend = "CTA_ADMIN"\n')
    with caplog.at_level(logging.WARNING), pytest.warns(DeprecationWarning, match="CTA_ADMIN"):
        assert isinstance(context.cta_client, CtaClientCtaAdmin)
    assert "deprecated" in caplog.text


def test_backend_is_only_needed_by_the_commands_using_it(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    used: list[AppContext] = []

    @click.command()
    @click.pass_obj
    def local(obj: AppContext) -> None:
        used.append(obj)

    config = tmp_path / "cta-cli.toml"
    config.touch()
    cta.add_command(local, "local-test")
    try:
        run(["-C", str(config), "local-test"])
    finally:
        cta.commands.pop("local-test")
    assert used

    with pytest.raises(SystemExit) as error:
        run(["-C", str(config), "-f", "json", "cta-version"])
    assert error.value.code == 1
    assert "The admin API is not configured" in capsys.readouterr().err


def test_errors_are_not_taken_as_markup(tmp_path: Path, capsys: pytest.CaptureFixture[str]):
    config = tmp_path / "cta-cli.toml"
    config.touch()
    with pytest.raises(SystemExit):
        run(["-C", str(config), "cta-version"])
    assert "[backends.GRPC]" in capsys.readouterr().err
