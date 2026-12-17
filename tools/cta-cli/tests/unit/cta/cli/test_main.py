# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import click
import pytest
from cta.cli.click_extension.aliases import ClickAliasedGroup
from cta.cli.click_extension.options import GLOBAL_OPTIONS
from cta.cli.main import cta, load_commands, run


@pytest.fixture
def configure_logging(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    logger = MagicMock()
    monkeypatch.setattr("cta.cli.context.configure_logging", logger)
    return logger


@pytest.fixture
def mock_config(tmp_path: Path, configure_logging: MagicMock) -> list[str]:
    config = tmp_path / "cta.toml"
    config.write_text(f'backend = "MOCK"\n[display]\nformat = "raw"\n[backends.MOCK]\nroot_dir = "{tmp_path}"\n')
    return ["-C", str(config)]


@pytest.mark.parametrize(
    "args",
    [
        ["--output", "json", "config", "view"],
        ["cf", "-o", "json", "view"],
        ["config", "view", "--output=json"],
        ["-o", "table", "cf", "--output", "raw", "view", "-o", "json"],
    ],
)
def test_output_placement(mock_config: list[str], args: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    run([*mock_config, *args])
    assert json.loads(capsys.readouterr().out)["display"]["format"] == "json"


def test_output_after_argument_formats_errors(mock_config: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        run([*mock_config, "-o", "table", "ta", "get", "ABC", "-o", "json"])
    assert error.value.code == 1
    assert capsys.readouterr().err.startswith("Error: tape(ABC) not found")


def test_output_after_separator_is_a_vid(mock_config: list[str], capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as error:
        run([*mock_config, "tape", "get", "--", "--output=json"])
    assert error.value.code == 1
    assert "tape(--output=json) not found" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("args", "level"),
    [
        (["cf", "--log-level", "info", "view"], "INFO"),
        (["--log-level", "WARNING", "cf", "view", "--log-level=error"], "ERROR"),
        (["cf", "view", "--debug"], "DEBUG"),
        (["--debug", "cf", "view", "--log-level", "critical"], "DEBUG"),
        (["--log-level", "INFO", "cf", "--debug", "view"], "DEBUG"),
    ],
)
def test_global_options_before_initialization(
    mock_config: list[str],
    configure_logging: MagicMock,
    args: list[str],
    level: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    run(["-C", "unused.toml", *args, "--config-file", mock_config[1], "-o", "json"])
    configure_logging.assert_called_once()
    assert configure_logging.call_args.args[0].level == level
    config = json.loads(capsys.readouterr().out)
    assert config["backend"] == "MOCK"
    assert config["logging"]["level"] == level


def test_workflow_options_with_trailing_config(mock_config: list[str], tmp_path: Path) -> None:
    jwt_file = tmp_path / "token"
    jwt_file.touch()
    with patch("cta.sdk.client.grpc.workflow.WorkflowRpcClient") as factory:
        client = factory.return_value
        client.last_response = None
        run(
            [
                "wf",
                "-u",
                "alice",
                "-g",
                "users",
                "--jwt-file",
                str(jwt_file),
                "--no-verify-cert",
                "--timeout",
                "42",
                "crt",
                "--storage-class",
                "SC",
                "--archive-id",
                "123",
                "--id",
                "1",
                "--path",
                "/test",
                "--uid",
                "1000",
                "--gid",
                "1001",
                *mock_config,
            ]
        )
    factory.assert_called_once()
    assert client.workflow_cfg.timeout == 42
    assert client.workflow_cfg.jwt_token_file == jwt_file
    assert client.workflow_cfg.verify_cert is False
    client.send_create_event.assert_called_once()
    assert client.send_create_event.call_args.args[2] == ("alice", "users")


def test_command_flags_are_unique_and_include_global_options() -> None:
    load_commands("cta.cli.commands")
    global_flags = {flag for option in GLOBAL_OPTIONS for flag in option.opts + option.secondary_opts}

    def check(ctx: click.Context) -> None:
        command = ctx.command
        flags: set[str] = set()
        for param in command.get_params(ctx):
            if isinstance(param, click.Option):
                for flag in param.opts + param.secondary_opts:
                    assert flag not in flags, f"{ctx.command_path} declares {flag} twice"
                    flags.add(flag)
        assert global_flags <= flags, f"{ctx.command_path} is missing {global_flags - flags}"
        if isinstance(command, click.Group):
            for name, child in command.commands.items():
                check(click.Context(child, info_name=name, parent=ctx))

    check(click.Context(cta, info_name=cta.name, **cta.context_settings))


def test_nested_aliases_resolve_and_appear_in_help() -> None:
    root = ClickAliasedGroup("root")

    @root.group(aliases=["g"])
    def group() -> None:
        """Command group."""

    @group.command(aliases=["ls"])
    def list_items() -> None:
        """List items."""

    for parent, child, alias in [(root, group, "g"), (group, list_items, "ls")]:
        ctx = click.Context(parent)
        assert parent.get_command(ctx, alias) is child
        assert f"{child.name} ({alias})" in parent.get_help(ctx)
