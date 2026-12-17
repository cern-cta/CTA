# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Client of the admin API of the CTA frontend, through the native binding of the Rust client."""

from collections.abc import Iterator
from typing import Literal, override

from cta.sdk import _native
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
from cta.sdk.models import CtaVersion, Queue, RequestType


class QueueDaoGrpc(QueueDao):
    """The native DAO, with the `summary` method shared by all the backends."""

    def __init__(self, dao: _native.QueueDao) -> None:
        self._dao = dao

    @override
    def list(self, *, request_type: RequestType | None = None) -> Iterator[Queue]:
        return self._dao.list(request_type=request_type)


class CtaClientGrpc(CtaClient):
    def __init__(
        self,
        endpoint: str,
        *,
        auth_method: Literal["jwt", "kerberos"] = "jwt",
        jwt_token_file: str | None = None,
        ca_cert_file: str | None = None,
        server_name_override: str | None = None,
        timeout: float = 60,
    ) -> None:
        """Initialize the GRPC backend client.

        The connection is opened by the first command.

        Args:
            endpoint: The admin API: `host:port` or `https://host:port`, or `http://host:port` to connect without TLS.
            auth_method: How to authenticate: with a token (`"jwt"`, the default), or with the Kerberos ticket of the
                user (`"kerberos"`), as given by `kinit`.
            jwt_token_file: Path to the file with the JWT token. Only for the `"jwt"` method, which needs it.
            ca_cert_file: Path to a PEM file with the CA certificates to trust (default: those of the system).
            server_name_override: Host name expected in the certificate of the server, if it is not the one of the
                endpoint.
            timeout: How many seconds to wait for the frontend: for the connection, the answer to a command, and each
                record of a listing (default: `60`). It does not limit the duration of a whole listing.

        Raises:
            ValueError: If an argument is invalid.
        """
        if auth_method not in ("jwt", "kerberos"):
            raise ValueError(f"Unknown authentication method {auth_method!r}, possible options are: jwt, kerberos")
        if (auth_method == "jwt") != (jwt_token_file is not None):
            raise ValueError("The jwt authentication method needs a jwt_token_file, and kerberos does not accept one")
        self._client = _native.AdminClient(
            endpoint if "://" in endpoint else f"https://{endpoint}",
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
        return self._client.activity_mount_rule

    @property
    @override
    def admin_user(self) -> AdminUserDao:
        return self._client.admin_user

    @property
    @override
    def archive_route(self) -> ArchiveRouteDao:
        return self._client.archive_route

    @property
    @override
    def disk_instance(self) -> DiskInstanceDao:
        return self._client.disk_instance

    @property
    @override
    def disk_instance_space(self) -> DiskInstanceSpaceDao:
        return self._client.disk_instance_space

    @property
    @override
    def disk_system(self) -> DiskSystemDao:
        return self._client.disk_system

    @property
    @override
    def drive(self) -> DriveDao:
        return self._client.drive

    @property
    @override
    def failed_request(self) -> FailedRequestDao:
        return self._client.failed_request

    @property
    @override
    def group_mount_rule(self) -> GroupMountRuleDao:
        return self._client.group_mount_rule

    @property
    @override
    def logical_library(self) -> LogicalLibraryDao:
        return self._client.logical_library

    @property
    @override
    def media_type(self) -> MediaTypeDao:
        return self._client.media_type

    @property
    @override
    def mount_policy(self) -> MountPolicyDao:
        return self._client.mount_policy

    @property
    @override
    def physical_library(self) -> PhysicalLibraryDao:
        return self._client.physical_library

    @property
    @override
    def queue(self) -> QueueDao:
        return QueueDaoGrpc(self._client.queue)

    @property
    @override
    def recycle_bin_tape_file(self) -> RecycleBinTapeFileDao:
        return self._client.recycle_bin_tape_file

    @property
    @override
    def repack_queue(self) -> RepackQueueDao:
        return self._client.repack_queue

    @property
    @override
    def storage_class(self) -> StorageClassDao:
        return self._client.storage_class

    @property
    @override
    def tape_file(self) -> TapeFileDao:
        return self._client.tape_file

    @property
    @override
    def user_mount_rule(self) -> UserMountRuleDao:
        return self._client.user_mount_rule

    @property
    @override
    def virtual_organization(self) -> VirtualOrganizationDao:
        return self._client.virtual_organization
