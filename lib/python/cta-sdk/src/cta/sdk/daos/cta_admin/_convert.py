# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Conversions of the parts shared by several cta-admin records."""

from datetime import UTC, datetime
from typing import Any

from cta.sdk.models import EntryLog


def entry_log(raw_log: dict[str, Any]) -> EntryLog:
    """Convert a cta-admin log (`creationLog`, `lastModificationLog`, ...)."""
    return EntryLog(raw_log["username"], raw_log["host"], datetime.fromtimestamp(int(raw_log["time"]), tz=UTC))
