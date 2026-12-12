# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Configuration dataclasses for the Tape Alerting System."""

from dataclasses import dataclass, field
from typing import Literal, get_args

from cta.common.config import NOT_SET
from cta.common.logging import LoggingConfiguration

ResourceType = Literal["tape", "drive"]
CheckKind = Literal["consecutive_failures", "mount_count", "errors"]


@dataclass
class JobConfig:
    """One alerting job.

    Attributes:
        name: Unique job name, recorded with every alert the job raises.
        check: Detection rule applied to the sessions of each tape or drive.
            ``consecutive_failures`` counts failed sessions back to the previous success,
            ``mount_count`` counts every session and ``errors`` counts sessions reporting any of ``error_names``.
        resource_type: Whether the job watches tapes (by VID) or drives (by drive name).
        matching_sessions_threshold: Minimum number of matching sessions needed to raise the alert.
        distinct_counterpart_ids_threshold: Minimum number of distinct counterpart resources (drives for a tape
            job, tapes for a drive job) among the matching sessions.
        error_names: ``Error_*`` session counters matched by the ``errors`` check.
        perform_cta_action: Disable the tape or put the drive down through cta-admin when the alert is raised.
    """

    name: str
    check: CheckKind
    resource_type: ResourceType
    matching_sessions_threshold: int = 1
    distinct_counterpart_ids_threshold: int = 1
    error_names: list[str] = field(default_factory=list)
    perform_cta_action: bool = False

    def validate(self) -> JobConfig:
        if self.check not in get_args(CheckKind):
            raise ValueError(f"Job {self.name!r}: unknown check {self.check!r}, expected one of {get_args(CheckKind)}")
        if self.resource_type not in get_args(ResourceType):
            raise ValueError(
                f"Job {self.name!r}: unknown resource_type {self.resource_type!r}, "
                f"expected one of {get_args(ResourceType)}"
            )
        if self.matching_sessions_threshold < 1 or self.distinct_counterpart_ids_threshold < 1:
            raise ValueError(f"Job {self.name!r}: thresholds must be at least 1")
        if self.check == "errors" and not self.error_names:
            raise ValueError(f"Job {self.name!r}: the 'errors' check requires a non-empty error_names list")
        return self


@dataclass
class DatabaseConfig:
    """PostgreSQL connection settings.

    Connection parameters left unset, including the password, fall back to the standard ``PG*`` environment
    variables and ``~/.pgpass``.

    Attributes:
        schema: Schema holding the ``tape_session_finished`` and ``tas_alerts_raised`` tables.
    """

    host: str | None = None
    port: int | None = None
    dbname: str | None = None
    user: str | None = None
    password: str | None = None
    sslmode: str | None = None
    schema: str = "retention_3m"


@dataclass
class CtaAdminConfig:
    """Settings of the cta-admin backend used to disable tapes and put drives down."""

    exec_path: str = "/usr/bin/cta-admin"
    timeout: int = 60
    sss_keytab_file: str | None = None
    cta_conf_file: str | None = None


@dataclass
class TasConfig:
    """Tape Alerting System configuration.

    Attributes:
        instance: CTA instance whose sessions are scanned; matched against the ``instance`` column.
        rolling_window_hours: How far back sessions are examined and previously raised alerts are deduplicated.
    """

    instance: str = NOT_SET
    rolling_window_hours: int = 24
    logging: LoggingConfiguration = field(default_factory=lambda: LoggingConfiguration(level="INFO"))
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    cta_admin: CtaAdminConfig = field(default_factory=CtaAdminConfig)
    jobs: list[JobConfig] = field(default_factory=list)

    def validate(self) -> TasConfig:
        if self.instance is NOT_SET or not self.instance:
            raise ValueError("'instance' must be set")
        if self.rolling_window_hours < 1:
            raise ValueError(f"'rolling_window_hours' must be at least 1, got {self.rolling_window_hours}")
        names = [job.validate().name for job in self.jobs]
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"Duplicate job names: {', '.join(duplicates)}")
        return self
