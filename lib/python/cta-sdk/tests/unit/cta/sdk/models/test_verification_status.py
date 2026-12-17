# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the JSON of the verification statuses."""

import json
from datetime import UTC, datetime
from typing import Any

import pytest
from cta.sdk.models import VerificationStatus

_FIELDS = {"date": 1735689600, "status": "finished", "files_submitted": 10, "files_verified": 9, "files_failed": 1}


def test_json_round_trip():
    status = VerificationStatus.from_json(json.dumps(_FIELDS))
    assert status is not None
    assert status == VerificationStatus(datetime(2025, 1, 1, tzinfo=UTC), "finished", 10, 9, 1)
    assert json.loads(status.to_json()) == _FIELDS


@pytest.mark.parametrize("raw", ["", "  "])
def test_empty_is_none(raw: str):
    assert VerificationStatus.from_json(raw) is None


@pytest.mark.parametrize("name", ["date", "files_submitted", "files_verified", "files_failed"])
@pytest.mark.parametrize("value", ["1", 1.5, -1, True, None])
def test_invalid_number_is_rejected(name: str, value: Any):
    with pytest.raises(ValueError, match=r"`verification_status`: invalid JSON: invalid (type|value)"):
        VerificationStatus.from_json(json.dumps(_FIELDS | {name: value}))


@pytest.mark.parametrize(
    "raw", ["not json", "[]", "3", json.dumps(_FIELDS | {"status": 1}), json.dumps(_FIELDS | {"date": 10**30})]
)
def test_invalid_json_is_rejected(raw: str):
    with pytest.raises(ValueError):  # noqa: PT011 - the JSON parser has its own messages
        VerificationStatus.from_json(raw)


def test_missing_field_is_rejected():
    with pytest.raises(ValueError, match="missing field `status`"):
        VerificationStatus.from_json('{"date": 1}')
