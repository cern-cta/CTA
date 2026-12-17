# SPDX-FileCopyrightText: 2024-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Configuration dataclasses for the Tape Alerting System."""

from dataclasses import dataclass, field, fields
from typing import Literal, get_args

from cta.common.config import NOT_SET
from cta.common.logging import LoggingConfiguration

ResourceType = Literal["tape", "drive"]
AlertType = Literal["consecutive_failures", "session_count", "session_errors"]


@dataclass
class AlertConfig:
    """One alert definition, evaluated on every tape or drive of its resource type.

    Attributes:
        name: Unique alert name, recorded with every alert raised.
        type: Detection rule applied to the sessions of each tape or drive.
            ``consecutive_failures`` counts failed sessions back to the previous success, ``session_count`` counts
            every session and ``session_errors`` counts sessions reporting any of ``error_names``.
        resource_type: Whether the alert watches tapes (by VID) or drives (by drive name).
        min_matching_sessions: Minimum number of matching sessions needed to raise the alert.
        min_distinct_counterparts: Minimum number of distinct counterpart resources (drives for a tape
            alert, tapes for a drive alert) among the matching sessions.
        error_names: ``Error_*`` session counters matched by the ``session_errors`` alert type.
        perform_cta_action: Disable the tape or put the drive down when the alert is raised.
    """

    name: str
    type: AlertType
    resource_type: ResourceType
    min_matching_sessions: int = 1
    min_distinct_counterparts: int = 1
    error_names: list[str] = field(default_factory=list)
    perform_cta_action: bool = False

    def validate(self) -> AlertConfig:
        if self.type not in get_args(AlertType):
            raise ValueError(f"Alert {self.name!r}: unknown type {self.type!r}, expected one of {get_args(AlertType)}")
        if self.resource_type not in get_args(ResourceType):
            raise ValueError(
                f"Alert {self.name!r}: unknown resource_type {self.resource_type!r}, "
                f"expected one of {get_args(ResourceType)}"
            )
        if self.min_matching_sessions < 1 or self.min_distinct_counterparts < 1:
            raise ValueError(
                f"Alert {self.name!r}: min_matching_sessions and min_distinct_counterparts must be at least 1"
            )
        # The loader assigns TOML values unconverted, and a quoted "false" would be truthy.
        if type(self.perform_cta_action) is not bool:
            raise TypeError(
                f"Alert {self.name!r}: perform_cta_action must be true or false, got {self.perform_cta_action!r}"
            )
        if self.type == "session_errors" and not self.error_names:
            raise ValueError(
                f"Alert {self.name!r}: the 'session_errors' alert type requires a non-empty error_names list"
            )
        return self


@dataclass
class DatabaseConfig:
    """PostgreSQL connection settings; every connection parameter but ``sslmode`` is required.

    Attributes:
        sslmode: libpq ``sslmode``; defaults to libpq's own default, ``prefer``, which does not verify the server.
        schema: Schema holding the ``tape_session_finished`` and ``tas_alerts_raised`` tables.
    """

    host: str = NOT_SET
    port: int = NOT_SET
    dbname: str = NOT_SET
    user: str = NOT_SET
    password: str = NOT_SET
    sslmode: str = "prefer"
    schema: str = "retention_3m"

    def validate(self) -> DatabaseConfig:
        if missing := [f.name for f in fields(self) if getattr(self, f.name) is NOT_SET]:
            raise ValueError(f"'database' must set {', '.join(missing)}")
        return self


@dataclass
class CtaAdminAPIConfig:
    """The admin API of one scheduler backend; `scheduler_namespace` and `endpoint` are required.

    Attributes:
        scheduler_namespace: Scheduler namespace served by this backend, as reported by ``cta-admin drive ls`` and
            recorded in the ``sched_backend`` column of the sessions.
        endpoint: ``host:port`` of the admin API, or a URL (``http://host:port`` connects without TLS).
        auth_method: How to authenticate: with the token in ``jwt_token_file``, or with the Kerberos ticket of the user.
        jwt_token_file: File with the JWT token, required by the ``jwt`` method.
        ca_cert_file: PEM file with the CA certificates to trust, instead of those of the system.
        server_name_override: Name expected in the certificate of the server, if it is not the one of the endpoint.
    """

    scheduler_namespace: str = NOT_SET
    endpoint: str = NOT_SET
    auth_method: Literal["jwt", "kerberos"] = "jwt"
    jwt_token_file: str | None = None
    ca_cert_file: str | None = None
    server_name_override: str | None = None

    @property
    def is_configured(self) -> bool:
        """Whether any field is set, i.e. whether the section appears in the configuration."""
        return self != CtaAdminAPIConfig()

    def validate(self, key: str) -> CtaAdminAPIConfig:
        if missing := [f.name for f in fields(self) if getattr(self, f.name) is NOT_SET]:
            raise ValueError(f"'cta_admin_apis.{key}' must set {', '.join(missing)}")
        if self.auth_method not in ("jwt", "kerberos"):
            raise ValueError(
                f"'cta_admin_apis.{key}': unknown auth_method {self.auth_method!r}, expected jwt or kerberos"
            )
        if (self.auth_method == "jwt") != (self.jwt_token_file is not None):
            raise ValueError(f"'cta_admin_apis.{key}' must set jwt_token_file with the jwt auth_method, and only then")
        return self


@dataclass
class CtaAdminAPIsConfig:
    """Settings of the admin API clients used to disable tapes and put drives down.

    Attributes:
        timeout: How many seconds to wait for the connection and for the answer to a command.
        user: API of the user scheduler backend, required when an alert performs CTA actions. Without a repack API
            it handles every action.
        repack: Optional API of a separate repack scheduler backend, used for repacking tapes and for drives in
            its namespace. When set, drives are routed by scheduler namespace between the two apis.
    """

    timeout: float = 60
    user: CtaAdminAPIConfig = field(default_factory=CtaAdminAPIConfig)
    repack: CtaAdminAPIConfig = field(default_factory=CtaAdminAPIConfig)

    def validate(self) -> CtaAdminAPIsConfig:
        self.user.validate("user")
        if not self.repack.is_configured:
            return self
        self.repack.validate("repack")
        if self.user.scheduler_namespace == self.repack.scheduler_namespace:
            raise ValueError(
                "'cta_admin_apis.user' and 'cta_admin_apis.repack' must use different scheduler namespaces"
            )
        return self


@dataclass
class TasConfig:
    """Tape Alerting System configuration.

    Attributes:
        instance_filter: PostgreSQL regular expression that must match the whole ``instance`` column of the scanned
            sessions and of the previously raised alerts. None, the default, selects every instance.
        rolling_window_hours: How far back sessions are examined and previously raised alerts are deduplicated.
    """

    instance_filter: str | None = None
    rolling_window_hours: int = 24
    logging: LoggingConfiguration = field(default_factory=lambda: LoggingConfiguration(level="INFO"))
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    cta_admin_apis: CtaAdminAPIsConfig = field(default_factory=CtaAdminAPIsConfig)
    alerts: list[AlertConfig] = field(default_factory=list)

    def validate(self) -> TasConfig:
        if self.instance_filter == "":
            raise ValueError("'instance_filter' must not be empty; omit it to select every instance")
        if self.rolling_window_hours < 1:
            raise ValueError(f"'rolling_window_hours' must be at least 1, got {self.rolling_window_hours}")
        self.database.validate()
        names = [alert.validate().name for alert in self.alerts]
        if any(alert.perform_cta_action for alert in self.alerts):
            self.cta_admin_apis.validate()
        if duplicates := sorted({n for n in names if names.count(n) > 1}):
            raise ValueError(f"Duplicate alert names: {', '.join(duplicates)}")
        return self
