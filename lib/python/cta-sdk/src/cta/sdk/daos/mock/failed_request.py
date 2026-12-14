# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import builtins
from collections.abc import Iterator
from dataclasses import replace
from typing import override

from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.daos.protocols import FailedRequestDao
from cta.sdk.models import FailedRequest, FailedRequestSummary, RequestType


class FailedRequestDaoMock(FailedRequestDao):
    """Mock implementation of the failed request Dao.

    Note:
        `FailedRequestDao` has no `create`: failed requests are produced by the scheduler.
        Seed them through `CtaMockHandler.create`.
    """

    resource_type = FailedRequest

    def __init__(self, mock_handler: CtaMockHandler):
        self._handler = mock_handler

    @override
    def list(
        self,
        *,
        request_type: RequestType | None = None,
        tape_pool_name: str | None = None,
        vid: str | None = None,
        logs: bool = False,
    ) -> Iterator[FailedRequest]:
        for failed_request in self._handler.iter(self.resource_type):
            if request_type is not None and failed_request.request_type != request_type:
                continue
            if tape_pool_name is not None and failed_request.tape_pool_name != tape_pool_name:
                continue
            if vid is not None and (failed_request.tape_file is None or failed_request.tape_file.vid != vid):
                continue

            # The CLI only returns failure logs when asked for them.
            yield failed_request if logs else replace(failed_request, logs="")

    @override
    def delete(self, id: str, /) -> None:
        self._handler.delete(self.resource_type, id)

    @override
    def summary(self) -> builtins.list[FailedRequestSummary]:
        # `FailedRequest` carries no scheduler backend name, so unlike the CTA_ADMIN backend the
        # summary can only group by request type and leaves scheduler_backend_name empty.
        summaries: dict[RequestType, FailedRequestSummary] = {}

        for failed_request in self._handler.iter(self.resource_type):
            summary = summaries.setdefault(
                failed_request.request_type,
                FailedRequestSummary(
                    request_type=failed_request.request_type,
                    total_file_count=0,
                    total_byte_count=0,
                    scheduler_backend_name="",
                ),
            )
            summary.total_file_count += 1
            summary.total_byte_count += failed_request.archive_file.size

        return list(summaries.values())
