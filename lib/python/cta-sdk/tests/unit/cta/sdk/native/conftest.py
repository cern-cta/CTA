# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Runs the native clients against `cta-test-frontend`, which is built from the Rust workspace."""

import json
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from cta.sdk.client.admin_grpc import CtaClientGrpc

_REPOSITORY = Path(__file__).parents[8]
DATA = Path(__file__).parents[1] / "daos" / "cta_admin" / "data"


class Frontend:
    """A running test frontend."""

    def __init__(self, url: str, record: Path, token_file: Path) -> None:
        self.url = url
        self.token_file = token_file
        self._record = record

    def client(self, **kwargs: Any) -> CtaClientGrpc:
        return CtaClientGrpc(self.url, jwt_token_file=str(self.token_file), **kwargs)

    @property
    def calls(self) -> list[dict[str, Any]]:
        """The commands and events received, with the options of the commands as a dictionary."""
        calls = [json.loads(line) for line in self._record.read_text().splitlines()]
        for call in calls:
            command = call.get("command", {})
            call["options"] = {
                option["key"]: option.get("value", option.get("item"))
                for kind in ("optionBool", "optionUint64", "optionStr", "optionStrList")
                for option in command.get(kind, [])
            }
        return calls


@pytest.fixture(scope="session")
def frontend_binary() -> str:
    build = subprocess.run(
        ["cargo", "build", "--locked", "--package", "cta-test-frontend", "--message-format", "json"],  # noqa: S607
        cwd=_REPOSITORY,
        stdout=subprocess.PIPE,
        check=True,
        text=True,
    )
    messages = [json.loads(line) for line in build.stdout.splitlines()]
    return next(
        message["executable"]
        for message in messages
        if message.get("executable") and message["target"]["name"] == "cta-test-frontend"
    )


@pytest.fixture
def start_frontend(frontend_binary: str, tmp_path: Path) -> Iterator[Callable[..., Frontend]]:
    token_file = tmp_path / "token"
    token_file.write_text("test-token\n")
    record = tmp_path / "calls.jsonl"
    record.touch()
    processes: list[subprocess.Popen[str]] = []

    def start(scenario: str = "normal", *options: str) -> Frontend:
        process = subprocess.Popen(  # noqa: S603 - the binary just built
            [frontend_binary, "--data", str(DATA), "--record", str(record), "--scenario", scenario, *options],
            stdout=subprocess.PIPE,
            text=True,
        )
        processes.append(process)
        assert process.stdout is not None
        return Frontend(process.stdout.readline().strip(), record, token_file)

    yield start
    for process in processes:
        process.kill()
        process.communicate()


@pytest.fixture
def frontend(start_frontend: Callable[..., Frontend]) -> Frontend:
    return start_frontend()
