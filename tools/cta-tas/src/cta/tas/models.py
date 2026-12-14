# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tape session and alert models."""

from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, NamedTuple

from cta.tas.config import AlertConfig, ResourceType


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
    drive_name: str
    instance: str | None = None
    scheduler_namespace: str | None = None
    mount_id: str | None = None
    host_name: str | None = None
    logical_library_name: str | None = None
    vid: str | None = None
    mount_type: str | None = None
    status: str | None = None
    tape_pool_name: str | None = None
    virtual_organisation_name: str | None = None
    mount_attempted: bool = True
    errors: Mapping[str, int] = field(default_factory=dict)

    @classmethod
    def from_row(cls, row: Mapping[str, Any]) -> TapeSession:
        """Build a session from a ``tape_session_finished`` row with its JSONB ``fields``."""
        fields: Mapping[str, Any] = row.get("fields") or {}
        mount_id = fields.get("mountId", fields.get("volReqId"))
        return cls(
            time=row["time"],
            drive_name=row["drive_name"],
            instance=row.get("instance"),
            scheduler_namespace=row.get("sched_backend"),
            mount_id=None if mount_id is None else str(mount_id),
            host_name=row.get("host_name"),
            logical_library_name=row.get("logical_library"),
            vid=row.get("vid"),
            mount_type=row.get("mount_type"),
            status=row.get("status"),
            tape_pool_name=row.get("tape_pool"),
            virtual_organisation_name=row.get("vo"),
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

    def resource_id(self, resource_type: ResourceType) -> str | None:
        """Return the VID or drive name identifying this session for the given resource type."""
        return self.vid if resource_type == "tape" else self.drive_name


class AlertRef(NamedTuple):
    """Identifies an alert across runs: at most one is raised per reference within the rolling window."""

    name: str
    resource_type: ResourceType
    resource_id: str


@dataclass
class Alert:
    """An alert raised by an alert definition for one tape or drive.

    ``sessions`` are the sessions matching ``config``, newest first.
    ``action`` and ``action_error`` describe the reaction taken, if any.
    """

    config: AlertConfig
    resource_id: str
    sessions: list[TapeSession]
    time: datetime = field(default_factory=lambda: datetime.now(UTC))
    action: str | None = None
    action_error: str | None = None

    @property
    def instance(self) -> str | None:
        """Instance of the newest matching session."""
        return self.sessions[0].instance if self.sessions else None

    @property
    def scheduler_namespace(self) -> str | None:
        """Scheduler namespace of the newest matching session."""
        return self.sessions[0].scheduler_namespace if self.sessions else None

    @property
    def counterpart_type(self) -> ResourceType:
        return "drive" if self.config.resource_type == "tape" else "tape"

    @property
    def counterpart_ids(self) -> list[str]:
        """Distinct counterpart resources involved: drives for a tape alert, tapes for a drive alert."""
        return list(dict.fromkeys(r for s in self.sessions if (r := s.resource_id(self.counterpart_type))))

    @property
    def mount_ids(self) -> list[str]:
        return [s.mount_id for s in self.sessions if s.mount_id is not None]

    @property
    def should_raise(self) -> bool:
        return (
            len(self.sessions) >= self.config.min_matching_sessions
            and len(self.counterpart_ids) >= self.config.min_distinct_counterparts
        )

    def describe(self, window_hours: int) -> str:
        return (
            f"{self.config.name}: {len(self.sessions)} session(s) on "
            f"{len(self.counterpart_ids)} {self.counterpart_type}(s) within {window_hours}h"
        )
