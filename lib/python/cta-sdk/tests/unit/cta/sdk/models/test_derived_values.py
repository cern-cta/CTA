# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the values the models derive from their fields."""

from datetime import UTC, datetime, timedelta

import pytest
from cta.sdk.models import (
    EntryLog,
    LabelFormat,
    MountType,
    RepackStatistics,
    Tape,
    TapeMetadata,
    TapeSession,
    TapeSessionState,
    TapeState,
    TapeStatistics,
)

_LOG = EntryLog("user", "host", datetime(2026, 1, 1, tzinfo=UTC))


def _tape(*, capacity: int, physical: int, logical: int, is_full: bool) -> Tape:
    return Tape(
        vid="V00001",
        media_type_name="LTO8",
        vendor="IBM",
        purchase_order="",
        logical_library_name="ll",
        physical_library_name="",
        tape_pool_name="tp",
        virtual_organization_name="vo",
        encryption_key_name=None,
        capacity=capacity,
        format=LabelFormat.CTA,
        state=TapeState.ACTIVE,
        state_reason="",
        verification_status=None,
        statistics=TapeStatistics(
            physical_usage=physical, logical_usage=logical, is_dirty=False, last_fseq=0, is_full=is_full, file_count=0
        ),
        metadata=TapeMetadata(
            creation=_LOG,
            update=_LOG,
            comment="",
            label=None,
            last_write=None,
            last_read=None,
            update_state_time=_LOG.time,
            update_state_info="",
            write_mount_count=0,
            read_mount_count=0,
        ),
    )


@pytest.mark.parametrize(
    ("capacity", "physical", "logical", "is_full", "expected"),
    [
        (1000, 500, 250, False, 0.25),
        (1000, 500, 250, True, 0.5),
        (1000, 2000, 1000, False, 0.5),  # more than the nominal capacity
        (0, 0, 0, False, 0),
        (0, 0, 0, True, 0),
    ],
)
def test_usage_ratio(capacity: int, physical: int, logical: int, is_full: bool, expected: float):
    assert _tape(capacity=capacity, physical=physical, logical=logical, is_full=is_full).usage_ratio == expected


def test_usage_ratio_follows_the_statistics():
    tape = _tape(capacity=1000, physical=500, logical=250, is_full=False)
    tape.statistics.logical_usage = 500
    assert tape.usage_ratio == 0.5


def test_speed_follows_the_session():
    session = TapeSession(
        id=1,
        vid="V00001",
        tape_pool_name="tp",
        mount_type=MountType.ARCHIVE,
        file_transferred_count=1,
        byte_transferred_count=1000,
        virtual_organization_name="vo",
        state=TapeSessionState.TRANSFERRING,
        duration=timedelta(0),
    )
    assert session.speed == 1000  # a session shorter than a second counts as one second
    session.byte_transferred_count = 5000
    session.duration = timedelta(seconds=10)
    assert session.speed == 500


@pytest.mark.parametrize(("transferred", "expected"), [(4, 6), (10, 0), (12, 0)])
def test_remaining_counts_stop_at_zero(transferred: int, expected: int):
    statistics = RepackStatistics(
        total_file_count=10,
        total_byte_count=100,
        transferred_file_count=transferred,
        transferred_byte_count=transferred * 10,
        failed_file_count=0,
        failed_byte_count=0,
    )
    assert statistics.remaining_file_count == expected
    assert statistics.remaining_byte_count == expected * 10
