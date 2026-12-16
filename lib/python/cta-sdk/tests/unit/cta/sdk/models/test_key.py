# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the key and the equality of the models."""

import dataclasses
import inspect
from datetime import UTC, datetime
from typing import Any, Final, get_origin

import pytest
from cta.sdk import models
from cta.sdk.models import (
    ArchiveFile,
    DiskFile,
    EntryLog,
    File,
    Metadata,
    Owner,
    QueueSummary,
    RecycleBinTapeFile,
    StorageClass,
    TapeFile,
)

_TIME = datetime(2026, 1, 1, tzinfo=UTC)

# The models whose key is made of their own fields only (not of those of nested models, see `test_nested_key`)
_KEYED_MODELS = [
    model
    for _, model in inspect.getmembers(models, inspect.isclass)
    if dataclasses.is_dataclass(model)
    and model not in (File, RecycleBinTapeFile)
    and any(get_origin(f.type) is Final for f in dataclasses.fields(model))
]


def _storage_class(name: str, replica_count: int) -> StorageClass:
    log = EntryLog("user", "host", _TIME)
    return StorageClass(name, "vo", replica_count, Metadata(log, log, ""))


def _file(archive_id: int, vid: str, fseq: int) -> File:
    return File(
        archive_file=ArchiveFile(archive_id, "sc", _TIME, 1, []),
        tape_file=TapeFile(vid=vid, copy_number=1, block_id=0, fseq=fseq),
        disk_file=DiskFile("42", "instance", "/path", Owner(1, 2)),
    )


@pytest.mark.parametrize("model", _KEYED_MODELS)
def test_key_is_made_of_the_final_fields(model: type[Any]):
    obj = object.__new__(model)
    names = [f.name for f in dataclasses.fields(model) if get_origin(f.type) is Final]
    for name in names:
        object.__setattr__(obj, name, f"value of {name}")

    values = [f"value of {name}" for name in names]
    assert obj.key() == (values[0] if len(values) == 1 else tuple(values))


def test_nested_key():
    file = _file(7, "V00001", 3)
    assert file.key() == (7, "V00001", 3)
    assert RecycleBinTapeFile(file, "42", _TIME, "", "vo").key() == file.key()


def test_equality_compares_all_fields():
    storage_class = _storage_class("sc", 1)
    same = _storage_class("sc", 1)
    other = _storage_class("sc", 2)
    assert storage_class == same
    assert storage_class != other
    assert storage_class.key() == other.key()


def test_tape_file_key():
    copy = TapeFile(vid="V00001", copy_number=1, block_id=0, fseq=3)
    other = dataclasses.replace(copy, copy_number=2)
    assert copy != other
    assert copy.key() == other.key() == ("V00001", 3)


def test_queue_summary_key():
    summary = QueueSummary("tape_pool_name", "tp", queued_file_count=5)
    assert summary.key() == QueueSummary("tape_pool_name", "tp").key() == ("tape_pool_name", "tp")
