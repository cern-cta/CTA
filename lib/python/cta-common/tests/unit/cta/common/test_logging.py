# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import gzip
import logging
from pathlib import Path

import pytest
from cta.common.logging import RotatingCompressingGroupFileHandler

# With microseconds, for each rotation of a test to have its own name
_DATE_FORMAT = "%Y-%m-%d_%H:%M:%S.%f"


def _log(file: Path, messages: list[str], *, keep: int) -> None:
    """Log the messages, with a rotation before each one but the first."""
    handler = RotatingCompressingGroupFileHandler(file, _DATE_FORMAT, max_bytes=1, backup_count=keep)
    for message in messages:
        handler.handle(logging.LogRecord("test", logging.INFO, __file__, 1, message, None, None))
    handler.close()


def test_rotation_keeps_the_last_files(tmp_path: Path):
    log = tmp_path / "cta.log"
    _log(log, [f"message {i}" for i in range(6)], keep=2)
    rotated = sorted(tmp_path.glob("cta.log-*.gz"))
    assert [gzip.decompress(file.read_bytes()).decode() for file in rotated] == ["message 3\n", "message 4\n"]
    assert log.read_text() == "message 5\n"


def test_rotation_deletes_no_other_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    working_directory = tmp_path / "cwd"
    logs = tmp_path / "logs"
    others = [
        *(working_directory / f"backup-{i}.gz" for i in range(3)),
        logs / "backup.gz",
        logs / "other.log-2020-01-01_00:00:00.000000.gz",
        logs / "cta.log-before-upgrade.gz",
    ]
    for file in others:
        file.parent.mkdir(exist_ok=True)
        file.touch()
    monkeypatch.chdir(working_directory)
    _log(logs / "cta.log", ["a", "b", "c", "d"], keep=1)
    assert all(file.exists() for file in others)
    assert len(list(logs.iterdir())) == 3 + 2  # with the log and its rotated file
