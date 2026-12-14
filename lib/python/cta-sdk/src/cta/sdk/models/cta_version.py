# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import dataclass


@dataclass(frozen=True)
class ComponentVersion:
    """The version of one side of the connection (the client or the frontend).

    Attributes:
        version: CTA version of the component
        proto_version: Version of the protobuf interface (`xrootd-ssi-protobuf-interface`), if reported
    """

    version: str
    proto_version: str | None


@dataclass(frozen=True)
class CtaVersion:
    """CTA client and server configuration information.

    Attributes:
        cli_version: The version of cli client used
        server_version: The version of frontend used
        catalogue_connection_string: Connection string of catalogue used by the frontend
        catalogue_version: Version of CTA's catalogue
        is_upgrading: Boolean
        scheduler_backend_name: Scheduler's name used by the frontend
        instance_name: Namespace used by current deployment
    """

    cli_version: ComponentVersion
    server_version: ComponentVersion
    catalogue_connection_string: str
    catalogue_version: str
    is_upgrading: bool
    scheduler_backend_name: str
    instance_name: str
