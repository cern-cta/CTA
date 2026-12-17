# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the classes of the native module, and for their type stubs."""

import ast
import copy
import dataclasses
import importlib.util
import inspect
import pickle
from datetime import UTC, datetime
from enum import Enum
from pathlib import Path
from typing import Any

import pytest
from cta.sdk import _native
from cta.sdk.daos import protocols
from cta.sdk.models import (
    EntryLog,
    LabelFormat,
    Metadata,
    TapePool,
    TapePoolStatistics,
    TapeState,
)

_SDK = Path(__file__).parents[5]
_LOG = EntryLog("user", "host", datetime(2026, 1, 1, tzinfo=UTC))


def _pool() -> TapePool:
    return TapePool("tp", "vo", 1, None, ["supply"], TapePoolStatistics(1, 2, 100, 50), Metadata(_LOG, _LOG, "c"))


def test_stubs_are_up_to_date():
    """Run `scripts/gen_native_stubs.py` if this fails."""
    spec = importlib.util.spec_from_file_location("gen_native_stubs", _SDK / "scripts" / "gen_native_stubs.py")
    assert spec is not None
    assert spec.loader is not None
    script = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(script)
    # the formatting is the one of Ruff
    assert ast.dump(ast.parse(script.STUB_FILE.read_text())) == ast.dump(ast.parse(script.stubs()))


def test_client_stub_has_the_native_arguments():
    stub = ast.parse((_SDK / "src" / "cta" / "sdk" / "_native.pyi").read_text())
    [client] = [node for node in stub.body if isinstance(node, ast.ClassDef) and node.name == "AdminClient"]
    new = client.body[1]
    assert isinstance(new, ast.FunctionDef)
    parameters = inspect.signature(_native.AdminClient).parameters.values()
    assert [a.arg for a in new.args.kwonlyargs] == [p.name for p in parameters if p.kind is p.KEYWORD_ONLY]
    defaults = [None if d is None else ast.literal_eval(d) for d in new.args.kw_defaults]
    assert defaults == [None if p.default is p.empty else p.default for p in parameters if p.kind is p.KEYWORD_ONLY]


@pytest.mark.parametrize(
    ("dao", "protocol"),
    [(_native.TapeDao, protocols.TapeDao), (_native.TapePoolDao, protocols.TapePoolDao)],
)
def test_dao_has_the_arguments_of_the_protocol(dao: type[Any], protocol: type[Any]):
    def methods(cls: type[Any]) -> dict[str, list[tuple[str, Any, Any]]]:
        return {
            name: [(p.name, p.kind, p.default) for p in inspect.signature(method).parameters.values()]
            for name, method in vars(cls).items()
            if not name.startswith("_")
        }

    assert methods(dao) == methods(protocol)


def test_behaves_as_a_dataclass():
    pool = _pool()
    assert dataclasses.is_dataclass(pool)
    assert dataclasses.asdict(pool)["metadata"]["creation"]["user_name"] == "user"
    assert dataclasses.replace(pool, name="other").name == "other"
    assert dataclasses.replace(pool, name="other") != pool
    assert pool == copy.copy(pool) == copy.deepcopy(pool) == pickle.loads(pickle.dumps(pool))  # noqa: S301
    assert repr(pool.statistics) == "TapePoolStatistics(tape_count=1, file_count=2, capacity=100, usage=50)"
    match pool:
        case TapePool(name, virtual_organization_name=organization):
            assert (name, organization) == ("tp", "vo")


def test_nested_values_are_shared():
    pool = _pool()
    pool.statistics.usage = 100
    pool.supply_tape_pool_names.append("second")
    assert pool.statistics.usage_percent == 1
    assert pool.supply_tape_pool_names == ["supply", "second"]
    assert copy.deepcopy(pool).statistics is not pool.statistics


def test_frozen_models():
    assert hash(_LOG) == hash(copy.deepcopy(_LOG))
    log: Any = _LOG
    with pytest.raises(AttributeError):
        log.user_name = "other"
    with pytest.raises(TypeError, match="unhashable"):
        hash(_pool())


def test_types_are_checked():
    pool: Any = _pool()
    for name, value in {
        "name": 3,
        "min_writable_tape_count": -1,
        "statistics": None,
        "supply_tape_pool_names": ["a", 1],
    }.items():
        with pytest.raises((TypeError, OverflowError)):
            setattr(pool, name, value)
    assert pool == _pool()


@pytest.mark.parametrize(
    ("enum", "names"),
    [
        (LabelFormat, ["CTA", "OSM", "ENSTORE", "ENSTORE_LARGE"]),
        (TapeState, ["ACTIVE", "DISABLED", "BROKEN", "EXPORTED", "REPACKING", "REPACKING_DISABLED"]),
    ],
)
def test_enums(enum: type[Enum], names: list[str]):
    assert issubclass(enum, Enum)
    assert [member.name for member in enum] == [member.value for member in enum] == names
    for member in enum:
        assert enum[member.name] is enum(member.value) is member
        assert pickle.loads(pickle.dumps(member)) is copy.deepcopy(member) is member  # noqa: S301
