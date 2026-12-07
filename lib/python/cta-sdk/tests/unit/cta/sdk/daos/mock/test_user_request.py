# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import pytest
from cta.sdk.daos.mock import UserRequestDaoMock
from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.models import RequestType


@pytest.fixture
def dao(handler: CtaMockHandler) -> UserRequestDaoMock:
    return UserRequestDaoMock(handler)


class TestList:
    def test_list_all(self, dao: UserRequestDaoMock):
        assert len(list(dao.list())) == 2

    def test_filter_archive(self, dao: UserRequestDaoMock):
        reqs = list(dao.list(request_type=RequestType.ARCHIVE))
        assert len(reqs) == 1
        assert reqs[0].request_type is RequestType.ARCHIVE
        assert reqs[0].vid is None

    def test_filter_retrieve(self, dao: UserRequestDaoMock):
        reqs = list(dao.list(request_type=RequestType.RETRIEVE))
        assert len(reqs) == 1
        assert reqs[0].vid == "V00001"


class TestSummary:
    def test_summary_static_helper(self, dao: UserRequestDaoMock):
        reqs = list(dao.list(request_type=RequestType.RETRIEVE))
        summaries = UserRequestDaoMock.summary(reqs, group_by="tape_pool_name")
        assert len(summaries) == 1
        summary = summaries[0]
        assert summary.group_id == "tp_ci"
        assert summary.queued_file_count == 4
        assert summary.tapes_count == 1

    def test_summary_rejects_mixed_request_types(self, dao: UserRequestDaoMock):
        with pytest.raises(ValueError, match="Only treat same type"):
            UserRequestDaoMock.summary(list(dao.list()), group_by="tape_pool_name")

    def test_summary_empty(self, dao: UserRequestDaoMock):
        assert UserRequestDaoMock.summary([], group_by="tape_pool_name") == []
