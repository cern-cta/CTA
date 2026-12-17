# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Main module referencing all CTA SDK exceptions."""

from typing import Any


class CtaSdkError(Exception):
    """Base class for all CTA interaction errors."""


class BackendError(CtaSdkError):
    """CTA backend generic error."""

    def __init__(
        self,
        error: str,
        return_code: int | None = None,
        request_info: Any = None,
        *args: object,
        grpc_status: str | None = None,
    ) -> None:
        """Initialize the error.

        Args:
            error: What went wrong.
            return_code: Exit code of `cta-admin`, with the CTA_ADMIN backend.
            request_info: The command which failed, if known.
            *args: Additional arguments of the exception.
            grpc_status: Name of the gRPC status (e.g. `UNAVAILABLE`), with the GRPC backend. None if the error is not
                the status of a call.
        """
        self.error = error
        self.return_code = return_code
        self.request_info = request_info
        self.grpc_status = grpc_status
        code = return_code if grpc_status is None else grpc_status
        detail = "" if code is None else f" ({code})"
        super().__init__(f"CTA Backend critical error{detail}: {error.strip()}", *args)


class UserError(BackendError):
    """The CTA frontend rejected the command.

    The error message specifies the reason for the rejection.
    """

    #: Exit code used by `cta-admin` for errors caused by the user's command.
    RETURN_CODE = 2

    def __init__(self, error: str, request_info: Any = None, *args: object, grpc_status: str | None = None) -> None:
        super().__init__(error, self.RETURN_CODE, request_info, *args, grpc_status=grpc_status)


class ResourceNotFoundError(CtaSdkError):
    """Resource not found in CTA.

    Raised only when a lookup (`get`) finds no matching resource.
    """

    def __init__(self, resource_type: str, id: dict[str, Any] | str, *args: object, **kwargs: object):
        self.resource_type = resource_type
        self.id = id
        super().__init__(f"{resource_type}({id}) not found", *args, **kwargs)


class ResourceConflictError(CtaSdkError):
    """More than one resource found where only one was expected (raised only by lookups)."""

    def __init__(self, resource_type: str, id: dict[str, Any] | str, match_count: int, *args: object, **kwargs: object):
        self.resource_type = resource_type
        self.id = id
        self.match_count = match_count
        super().__init__(f"{resource_type}({id}) has multiple matches ({match_count})", *args, **kwargs)


class WorkflowError(CtaSdkError):
    """Base class for the errors of the workflow events."""


class WorkflowConfigError(WorkflowError):
    """The event was not sent, as it or the configuration is incomplete."""


class WorkflowRpcError(WorkflowError):
    """The event could not be sent, or the workflow API rejected it or failed to process it."""

    def __init__(self, error: str, *args: object, grpc_status: str | None = None) -> None:
        """Initialize the error.

        Args:
            error: What went wrong.
            *args: Additional arguments of the exception.
            grpc_status: Name of the gRPC status (e.g. `UNAVAILABLE`). None if the error is not the status of a call.
        """
        self.error = error
        self.grpc_status = grpc_status
        detail = "" if grpc_status is None else f" ({grpc_status})"
        super().__init__(f"Workflow event failed{detail}: {error.strip()}", *args)
