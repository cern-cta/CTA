# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the checksum values, with the same cases as `hex_to_byte_array` in lib/rust/cta-model."""

import pytest
from cta.sdk.models import Checksum, ChecksumAlgorithm


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("058801ab", "058801ab"),
        ("DEADBEEF", "deadbeef"),
        ("0x1a2b", "1a2b"),
        ("0X1A2B", "1a2b"),
        ("0x1a2", "01a2"),
        ("f", "0f"),
        ("", ""),
        ("0x", ""),
    ],
)
def test_value_is_normalized(value: str, expected: str):
    checksum = Checksum(ChecksumAlgorithm.ADLER32, value)
    assert checksum.value == expected
    assert checksum == Checksum(ChecksumAlgorithm.ADLER32, expected)


@pytest.mark.parametrize("value", ["12zz", "hello", "12 34", "1a\n", "0x0x12"])
def test_invalid_value_is_rejected(value: str):
    with pytest.raises(ValueError, match="not a hexadecimal value"):
        Checksum(ChecksumAlgorithm.ADLER32, value)
