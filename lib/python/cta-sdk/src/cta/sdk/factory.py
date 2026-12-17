# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Module for obtaining concrete CtaClient instances.

This module provides a factory function for instantiating the appropriate
CtaClient implementation based on the requested backend.
"""

from importlib import import_module
from typing import Any, Literal

from cta.sdk.client.admin_grpc import CtaClientGrpc
from cta.sdk.client.protocol import CtaClient


def get_cta_client(backend: Literal["GRPC", "MOCK"], *args: Any, **kwargs: Any) -> CtaClient:
    """Return a concrete CtaClient instance for the given backend.

    Factory function that selects and instantiates the appropriate
    CtaClient subclass based on the `backend` identifier.

    Args:
        backend: Name of the backend to use: `"GRPC"` or `"MOCK"`.
        *args: Positional arguments forwarded to the client constructor.
        **kwargs: Keyword arguments forwarded to the client constructor.
            For `"GRPC"` backend, see
            [CtaClientGrpc][cta.sdk.client.admin_grpc.CtaClientGrpc] for accepted
            parameters.
            For `"MOCK"` backend, see
            [CtaClientMock][cta.sdk.client.mock.CtaClientMock] for accepted
            parameters.

    Warning:
        Use `"MOCK"` backend only for unit tests, there is nothing behind just raw local files,
        no scheduler, no catalogue DB, no real frontend.

    Returns:
        A concrete CtaClient instance for the requested backend.

    Raises:
        NotImplementedError: If `backend` is not a recognized value.

    Example:
        ```python
        from cta.sdk import get_cta_client

        client = get_cta_client("GRPC", "cta-admin-api.example.org:17017", jwt_token_file="/etc/cta/token.jwt")
        ```
    """
    if backend == "GRPC":
        return CtaClientGrpc(*args, **kwargs)
    elif backend == "MOCK":
        try:
            import_module("cattrs")
        except ImportError as e:
            raise ImportError("Cannot instantiate CtaClient with MOCK backend: [dev] extra is not installed") from e
        from cta.sdk.client.mock import CtaClientMock

        return CtaClientMock(*args, **kwargs)
    else:
        raise NotImplementedError(f"Backend {backend!r} is not available")
