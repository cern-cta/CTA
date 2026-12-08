# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tape session and alert models."""

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from cta.tas.config import Target


def _as_int(value: Any, default: int = 0) -> int:
    # The log ingestion may store numeric counters as JSON strings or booleans.
    try:
        return int(value)
    except TypeError, ValueError:
        return default


@dataclass(frozen=True)
class TapeSession:
    """A finished cta-taped tape session, as stored in ``tape_session_finished``."""

    time: datetime
    mount_id: str | None = None
    drive: str | None = None
    host: str | None = None
    library: str | None = None
    vid: str | None = None
    mount_type: str | None = None
    status: str | None = None
    tape_pool: str | None = None
    vo: str | None = None
    mount_attempted: bool = True
    errors: Mapping[str, int] = field(default_factory=dict)

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> TapeSession:
        """Build a session from a ``tape_session_finished`` row with its JSONB ``fields``."""
        fields: Mapping[str, Any] = row.get("fields") or {}
        mount_id = fields.get("mountId", fields.get("volReqId"))
        return cls(
            time=row["time"],
            mount_id=None if mount_id is None else str(mount_id),
            drive=row.get("drive_name"),
            host=row.get("host_name"),
            library=row.get("logical_library"),
            vid=row.get("vid"),
            mount_type=row.get("mount_type"),
            status=row.get("status"),
            tape_pool=row.get("tape_pool"),
            vo=row.get("vo"),
            # Absent on sessions logged before the field existed: assume a mount was attempted.
            mount_attempted=bool(_as_int(fields.get("mountAttempted"), default=1)),
            errors={k: n for k, v in fields.items() if k.startswith("Error_") and (n := _as_int(v)) > 0},
        )

    @property
    def failed(self) -> bool:
        """Whether the session failed after attempting a mount."""
        return self.status == "failure" and self.mount_attempted

    @property
    def succeeded(self) -> bool:
        return self.status == "success"

    def has_any_error(self, names: Collection[str]) -> bool:
        return any(name in self.errors for name in names)

    def unit(self, target: Target) -> str | None:
        """Return the VID or drive name identifying this session for the given target."""
        return self.vid if target == "tape" else self.drive


@dataclass
class Alert:
    """An alert raised by a job for one tape or drive.

    ``sessions`` are the sessions matching the job, newest first.
    ``action`` and ``action_error`` describe the reaction taken, if any.
    """

    job: str
    target: Target
    item: str
    sessions: list[TapeSession]
    threshold_failure: int
    threshold_units: int
    time: datetime = field(default_factory=lambda: datetime.now(UTC))
    action: str | None = None
    action_error: str | None = None

    @property
    def counterpart(self) -> Target:
        return "drive" if self.target == "tape" else "tape"

    @property
    def units(self) -> list[str]:
        """Distinct counterpart units involved: drives for a tape alert, tapes for a drive alert."""
        return list(dict.fromkeys(u for s in self.sessions if (u := s.unit(self.counterpart))))

    @property
    def mount_ids(self) -> list[str]:
        return [s.mount_id for s in self.sessions if s.mount_id is not None]

    @property
    def should_raise(self) -> bool:
        return len(self.sessions) >= self.threshold_failure and len(self.units) >= self.threshold_units

    def describe(self, window_hours: int) -> str:
        return (
            f"{self.job}: {len(self.sessions)} session(s) on {len(self.units)} {self.counterpart}(s) "
            f"within {window_hours}h"
        )
