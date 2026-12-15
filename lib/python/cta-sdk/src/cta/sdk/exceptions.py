# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Main module referencing all CTA SDK exceptions."""

from typing import Any


class CtaSdkError(Exception):
    """Base class for all CTA interaction errors."""


class BackendError(CtaSdkError):
    """CTA backend generic error."""

    def __init__(self, error: str, return_code: int, request_info: Any, *args: object, **kwargs: object) -> None:
        self.error = error
        self.return_code = return_code
        self.request_info = request_info
        super().__init__(f"CTA Backend critical error ({return_code}): {error.strip()}", *args, **kwargs)


class UserError(BackendError):
    """The CTA frontend rejected the command.

    The error message specifies the reason for the rejection.
    """

    #: Exit code used by `cta-admin` for errors caused by the user's command.
    RETURN_CODE = 2

    def __init__(self, error: str, request_info: Any, *args: object, **kwargs: object) -> None:
        super().__init__(error, self.RETURN_CODE, request_info, *args, **kwargs)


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
