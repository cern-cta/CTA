# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Configuration dataclasses for CTA Operations Cli.

This module defines the application configuration structure, including
display settings, backend selection, and logging configuration.
"""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

from cta.common.config import NOT_SET
from cta.common.logging import LoggingConfiguration


@dataclass
class UdevPropertiesMap:
    library_name_key: str = "CTA_NAME"
    drive_name_key: str = "CTA_NAME"
    drive_library_address_key: str = "CTA_LIBRARY_ADDRESS"
    drive_library_ordinal_key: str = "CTA_LIBRARY_ORDINAL"


@dataclass
class TapeServerConfig:
    udev_properties_map: UdevPropertiesMap = field(default_factory=UdevPropertiesMap)


@dataclass
class GrpcBackendConfig:
    """Configuration of the GRPC backend, which connects to the admin API.

    Attributes:
        endpoint: The admin API: `host:port`, or a URL (`http://host:port` connects without TLS).
        auth_method: How to authenticate: with the token in `jwt_token_file`, or with the Kerberos ticket of the user.
        jwt_token_file: Path to the file with the JWT token, for the "jwt" method.
        ca_cert_file: Path to a PEM file with the CA certificates to trust, instead of those of the system.
        server_name_override: Name expected in the certificate of the server, if it is not the one of the endpoint.
        timeout: How many seconds to wait for the connection, the answer to a command, and each record of a listing.
    """

    endpoint: str = NOT_SET
    auth_method: Literal["jwt", "kerberos"] = "jwt"
    jwt_token_file: str | None = None
    ca_cert_file: str | None = None
    server_name_override: str | None = None
    timeout: float = 60


@dataclass
class AdminBackendConfig:
    """Configuration of the CTA_ADMIN backend, which is deprecated.

    Attributes:
        exec_path: Path to the cta-admin executable for backend operations.
        timeout: Command execution timeout in seconds.
        retry: Number of retry attempts for failed operations.
        sss_keytab_file: Path to the XRootD SSS keytab, only used by the `cta-admin` of the CTA versions before 6.
        cta_conf_file: Path to CTA Cli configuration file.
    """

    exec_path: str = "/usr/bin/cta-admin"
    timeout: int = 60
    sss_keytab_file: str | None = None
    cta_conf_file: str | None = None


@dataclass
class MockBackendConfig:
    """Configuration for MOCK backend execution.

    Attributes:
        root_dir: Directory where the MOCK backend stores its JSON files.
    """

    root_dir: str = NOT_SET


@dataclass
class BackendsConfig:
    """Configuration container for supported backends.

    Attributes:
        GRPC: Configuration for the GRPC backend.
        CTA_ADMIN: Configuration for the CTA_ADMIN backend.
        MOCK: Configuration for the MOCK backend.
    """

    GRPC: GrpcBackendConfig = field(default_factory=GrpcBackendConfig)
    CTA_ADMIN: AdminBackendConfig = field(default_factory=AdminBackendConfig)
    MOCK: MockBackendConfig = field(default_factory=MockBackendConfig)


@dataclass
class WorkflowConfig:
    """Configuration of the `workflow` commands.

    Attributes:
        disk_buffer_mode: Predefined disk buffer URLs, for testing and troubleshooting.
        frontend_endpoint: Endpoint of the workflow API: `host:port`, or a URL.
        disk_endpoint: Disk buffer endpoint (e.g. EOS instance).
        disk_instance: Name of the disk instance sending the events.
        jwt_token_file: Optional path to a file containing the JWT used to authenticate.
        timeout: Timeout in seconds.
        verify_cert: Whether to verify the TLS certificate of the server against the CAs of the system. If not,
            `ca_cert_file` is required.
        ca_cert_file: Path to a PEM file with the CA or server certificate to trust when `verify_cert` is false.
        server_name_override: Name expected in the certificate of the server, if it is not the one of the endpoint.
    """

    disk_buffer_mode: Literal["eos-test"] | None = None
    frontend_endpoint: str | None = "localhost:10956"
    disk_endpoint: str = "localhost:10955"
    disk_instance: str = "ctaeos"
    jwt_token_file: Path | None = None
    timeout: int = 30
    verify_cert: bool = True
    ca_cert_file: Path | None = None
    server_name_override: str | None = None


@dataclass
class TableColumnsConfig:
    """
    Table column overrides.

    You can provide a list of fields to force-include and/or
    a list fields to force-exclude in the table output.

    Attributes:
        table_name: The name of the model type in PascalCase
        exclude_fields: A list of attributes to exclude from the table output (CTA sdk naming convention with .
            separation)
    """

    table_name: str
    exclude_fields: list[str] = field(default_factory=list)


@dataclass
class DisplayConfig:
    """Display output configuration.

    Attributes:
        format: Output format - "table" for tabular display, "json" for JSON,
            or "raw" for raw object representation.
    """

    format: Literal["table", "json", "raw"] = "table"
    chunk_size: int = 1000  # Number of objects to include in each chunk for display
    pretty_table: bool = True
    pretty_json: bool = True
    columns: list[TableColumnsConfig] = field(default_factory=list)


@dataclass
class AppConfig:
    """Main application configuration.

    This dataclass aggregates all configuration sections for the Cli application,
    including display settings, logging, backend selection, and backend-specific configs.

    Attributes:
        display: Display configuration for output formatting.
        logging: Logging configuration for console and file logging.
        backend: Selected backend type: "GRPC", "MOCK", or "CTA_ADMIN", which is deprecated.
        backends: Container for all backend configurations.
        cta_catalogue_conn_file: Path to CTA catalogue connection configuration file.
        tape_server: Configuration for tape server interactions.
        workflow: Optional configuration for the workflow frontend.
    """

    display: DisplayConfig = field(default_factory=DisplayConfig)
    logging: LoggingConfiguration = field(default_factory=lambda: LoggingConfiguration(level="INFO"))
    backend: Literal["GRPC", "CTA_ADMIN", "MOCK"] = "GRPC"
    backends: BackendsConfig = field(default_factory=BackendsConfig)
    cta_catalogue_conn_file: str = "/etc/cta/cta-catalogue.conf"
    tape_server: TapeServerConfig = field(default_factory=TapeServerConfig)
    workflow: WorkflowConfig = field(default_factory=WorkflowConfig)

    def validate(self) -> AppConfig:
        """Validate the configuration.

        Performs any necessary validation of configuration values.

        Returns:
            Self for method chaining.
        """
        if self.backend not in ["GRPC", "CTA_ADMIN", "MOCK"]:
            raise ValueError(f"Unknown backend {self.backend!r} selected, possible options are: GRPC, CTA_ADMIN, MOCK")
        if self.backend == "MOCK" and self.backends.MOCK.root_dir is NOT_SET:
            raise ValueError("MOCK backend selected but not root_dir config provided")
        return self
