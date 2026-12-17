# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the key and the equality of the models."""

import dataclasses
import inspect
from datetime import UTC, datetime, timedelta
from enum import Enum
from typing import Annotated, Any, Final, Literal, get_args, get_origin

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
    TapePool,
    TapePoolStatistics,
)

_TIME = datetime(2026, 1, 1, tzinfo=UTC)

# The models with a key
_KEYED_MODELS = [
    model
    for _, model in inspect.getmembers(models, inspect.isclass)
    if dataclasses.is_dataclass(model) and any(get_origin(f.type) is Final for f in dataclasses.fields(model))
]


def _sample(hint: Any, name: str) -> Any:  # noqa: PLR0911 - a case per kind of type
    """Return a value of type `hint`, telling the field it is for."""
    origin, args = get_origin(hint), get_args(hint)
    if origin in (Final, Annotated):
        return _sample(args[0], name)
    if origin is Literal:
        return args[0]
    if origin is not None and isinstance(origin, type) and origin in (list, dict):
        return origin()
    if args:  # optional
        return _sample(args[0], name)
    if isinstance(hint, type) and dataclasses.is_dataclass(hint):
        return hint(*(_sample(f.type, f.name) for f in dataclasses.fields(hint)))
    if issubclass(hint, Enum):
        return next(iter(hint))
    samples = {str: name, bool: True, int: len(name), float: 1.0, datetime: _TIME, timedelta: timedelta(1)}
    return samples[hint]


def _storage_class(name: str, replica_count: int) -> StorageClass:
    log = EntryLog("user", "host", _TIME)
    return StorageClass(name, "vo", replica_count, Metadata(log, log, ""))


def _file(archive_id: int, vid: str, fseq: int) -> File:
    return File(
        archive_file=ArchiveFile(archive_id, "sc", _TIME, 1, []),
        tape_file=TapeFile(vid=vid, copy_number=1, block_id=0, fseq=fseq),
        disk_file=DiskFile("42", "instance", "/path", Owner(1, 2)),
    )


def _final_values(obj: Any) -> list[Any]:
    values: list[Any] = []
    for field in dataclasses.fields(obj):
        if get_origin(field.type) is Final:
            value = getattr(obj, field.name)
            values += _final_values(value) if dataclasses.is_dataclass(value) else [value]
    return values


@pytest.mark.parametrize("model", _KEYED_MODELS)
def test_key_is_made_of_the_final_fields(model: type[Any]):
    obj = _sample(model, "")
    values = _final_values(obj)
    assert obj.key() == (values[0] if len(values) == 1 else tuple(values))


@pytest.mark.parametrize(
    ("model", "names"),
    [
        (models.ActivityMountRule, ["user_name", "disk_instance_name", "regex"]),
        (models.ArchiveRoute, ["storage_class_name", "copy_number", "type"]),
        (models.DiskInstanceSpace, ["name", "disk_instance_name"]),
        (models.Drive, ["name"]),
        (File, ["archive_file", "tape_file"]),
        (models.Queue, ["request_type", "tape_pool_name", "vid"]),
        (RecycleBinTapeFile, ["file"]),
        (models.RepackQueue, ["vid"]),
        (models.Tape, ["vid"]),
        (TapeFile, ["vid", "fseq"]),
        (TapePool, ["name"]),
    ],
)
def test_final_fields(model: type[Any], names: list[str]):
    assert [f.name for f in dataclasses.fields(model) if get_origin(f.type) is Final] == names


def test_tape_pool_key():
    log = EntryLog("user", "host", _TIME)
    pool = TapePool("tp", "vo", 1, None, [], TapePoolStatistics(0, 0, 0, 0), Metadata(log, log, ""))
    assert pool.key() == "tp"
    assert str(pool) == "TapePool(tp)"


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
