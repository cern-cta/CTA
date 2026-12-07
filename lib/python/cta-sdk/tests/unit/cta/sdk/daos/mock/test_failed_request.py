# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import pytest
from cta.sdk.daos.mock import FailedRequestDaoMock
from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import RequestType


@pytest.fixture
def dao(handler: CtaMockHandler) -> FailedRequestDaoMock:
    return FailedRequestDaoMock(handler)


class TestList:
    def test_list_all(self, dao: FailedRequestDaoMock):
        assert {fr.id for fr in dao.list()} == {"fr_archive", "fr_retrieve"}

    def test_filter_by_type(self, dao: FailedRequestDaoMock):
        assert {fr.id for fr in dao.list(request_type=RequestType.ARCHIVE)} == {"fr_archive"}

    def test_filter_by_tape_pool(self, dao: FailedRequestDaoMock):
        assert {fr.id for fr in dao.list(tape_pool_name="tp_ci")} == {"fr_archive", "fr_retrieve"}

    def test_filter_by_vid(self, dao: FailedRequestDaoMock):
        assert {fr.id for fr in dao.list(vid="V00002")} == {"fr_retrieve"}

    def test_logs_withheld_by_default(self, dao: FailedRequestDaoMock):
        assert {fr.logs for fr in dao.list()} == {""}

    def test_logs_included_when_requested(self, dao: FailedRequestDaoMock):
        assert {fr.logs for fr in dao.list(logs=True)} == {"archive boom", "retrieve boom"}


class TestSummary:
    def test_summary_groups_by_request_type(self, dao: FailedRequestDaoMock):
        summaries = {s.request_type: s for s in dao.summary()}
        assert set(summaries) == {RequestType.ARCHIVE, RequestType.RETRIEVE}
        assert summaries[RequestType.ARCHIVE].total_file_count == 1
        assert summaries[RequestType.ARCHIVE].total_byte_count == 1024


class TestDelete:
    def test_delete(self, dao: FailedRequestDaoMock):
        dao.delete("fr_archive")
        assert {fr.id for fr in dao.list()} == {"fr_retrieve"}

    def test_delete_missing_raises(self, dao: FailedRequestDaoMock):
        with pytest.raises(ResourceNotFoundError):
            dao.delete("ghost")
