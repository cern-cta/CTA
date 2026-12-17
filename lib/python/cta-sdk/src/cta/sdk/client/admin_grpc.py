# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Client of the admin API of the CTA frontend, through the native binding of the Rust client."""

from typing import Literal, NoReturn, override

from cta.sdk._native import AdminClient
from cta.sdk.client.protocol import CtaClient
from cta.sdk.daos.protocols import (
    ActivityMountRuleDao,
    AdminUserDao,
    ArchiveRouteDao,
    DiskInstanceDao,
    DiskInstanceSpaceDao,
    DiskSystemDao,
    DriveDao,
    FailedRequestDao,
    GroupMountRuleDao,
    LogicalLibraryDao,
    MediaTypeDao,
    MountPolicyDao,
    PhysicalLibraryDao,
    QueueDao,
    RecycleBinTapeFileDao,
    RepackQueueDao,
    StorageClassDao,
    TapeDao,
    TapeFileDao,
    TapePoolDao,
    UserMountRuleDao,
    VirtualOrganizationDao,
)
from cta.sdk.models import CtaVersion


def _not_available(resource: str) -> NoReturn:
    raise NotImplementedError(f"The GRPC backend does not support '{resource}' yet, use the CTA_ADMIN backend")


class CtaClientGrpc(CtaClient):
    def __init__(
        self,
        endpoint: str,
        *,
        auth_method: Literal["JWT"] = "JWT",
        jwt_token_file: str | None = None,
        ca_cert_file: str | None = None,
        server_name_override: str | None = None,
        timeout: float = 60,
    ) -> None:
        """Initialize the GRPC backend client.

        The connection is opened by the first command.

        Args:
            endpoint: URL of the admin API (`https://host:port`, or `http://host:port` without TLS).
            auth_method: How to authenticate. Only `"JWT"` is supported.
            jwt_token_file: Path to the file with the JWT token.
            ca_cert_file: Path to a PEM file with the CA certificates to trust (default: those of the system).
            server_name_override: Host name expected in the certificate of the server, if it is not the one of the
                endpoint.
            timeout: How many seconds to wait for the frontend: for the connection, the answer to a command, and each
                record of a listing (default: `60`). It does not limit the duration of a whole listing.

        Raises:
            ValueError: If an argument is invalid.
        """
        if auth_method != "JWT":
            raise ValueError(f"Unknown authentication method {auth_method!r}, possible options are: JWT")
        if jwt_token_file is None:
            raise ValueError("The JWT authentication method needs a jwt_token_file")
        self._client = AdminClient(
            endpoint,
            jwt_token_file=jwt_token_file,
            ca_cert_file=ca_cert_file,
            server_name_override=server_name_override,
            timeout=timeout,
        )

    @property
    @override
    def cta_version(self) -> CtaVersion:
        return self._client.version()

    @property
    @override
    def tape(self) -> TapeDao:
        return self._client.tape

    @property
    @override
    def tape_pool(self) -> TapePoolDao:
        return self._client.tape_pool

    @property
    @override
    def activity_mount_rule(self) -> ActivityMountRuleDao:
        _not_available("activity_mount_rule")

    @property
    @override
    def admin_user(self) -> AdminUserDao:
        _not_available("admin_user")

    @property
    @override
    def archive_route(self) -> ArchiveRouteDao:
        _not_available("archive_route")

    @property
    @override
    def disk_instance(self) -> DiskInstanceDao:
        _not_available("disk_instance")

    @property
    @override
    def disk_instance_space(self) -> DiskInstanceSpaceDao:
        _not_available("disk_instance_space")

    @property
    @override
    def disk_system(self) -> DiskSystemDao:
        _not_available("disk_system")

    @property
    @override
    def drive(self) -> DriveDao:
        _not_available("drive")

    @property
    @override
    def failed_request(self) -> FailedRequestDao:
        _not_available("failed_request")

    @property
    @override
    def group_mount_rule(self) -> GroupMountRuleDao:
        _not_available("group_mount_rule")

    @property
    @override
    def logical_library(self) -> LogicalLibraryDao:
        _not_available("logical_library")

    @property
    @override
    def media_type(self) -> MediaTypeDao:
        _not_available("media_type")

    @property
    @override
    def mount_policy(self) -> MountPolicyDao:
        _not_available("mount_policy")

    @property
    @override
    def physical_library(self) -> PhysicalLibraryDao:
        _not_available("physical_library")

    @property
    @override
    def queue(self) -> QueueDao:
        _not_available("queue")

    @property
    @override
    def recycle_bin_tape_file(self) -> RecycleBinTapeFileDao:
        _not_available("recycle_bin_tape_file")

    @property
    @override
    def repack_queue(self) -> RepackQueueDao:
        _not_available("repack_queue")

    @property
    @override
    def storage_class(self) -> StorageClassDao:
        _not_available("storage_class")

    @property
    @override
    def tape_file(self) -> TapeFileDao:
        _not_available("tape_file")

    @property
    @override
    def user_mount_rule(self) -> UserMountRuleDao:
        _not_available("user_mount_rule")

    @property
    @override
    def virtual_organization(self) -> VirtualOrganizationDao:
        _not_available("virtual_organization")
