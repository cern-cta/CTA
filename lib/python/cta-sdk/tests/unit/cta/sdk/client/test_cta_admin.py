# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from unittest.mock import MagicMock

from cta.sdk.client.cta_admin import CtaClientCtaAdmin
from cta.sdk.models import ComponentVersion


def test_empty_protobuf_version_is_none():
    client = CtaClientCtaAdmin.__new__(CtaClientCtaAdmin)
    client._cta_admin_wrapper = MagicMock(  # pyright: ignore[reportPrivateUsage]
        cta_version={
            "clientVersion": {"ctaVersion": "5.11", "xrootdSsiProtobufInterfaceVersion": ""},
            "serverVersion": {"ctaVersion": "5.11", "xrootdSsiProtobufInterfaceVersion": "v1.15"},
            "catalogueConnectionString": "postgresql:...",
            "catalogueVersion": "15.0",
            "isUpgrading": False,
            "schedulerBackendName": "ceph",
            "instanceName": "ci",
        }
    )

    version = client.cta_version

    assert version.cli_version == ComponentVersion("5.11", None)
    assert version.server_version == ComponentVersion("5.11", "v1.15")
