# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest
from cta.sdk.daos.mock import QueueDaoMock
from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.models import OrderBy, Queue, RequestType


@pytest.fixture
def dao(handler: CtaMockHandler) -> QueueDaoMock:
    return QueueDaoMock(handler)


class TestList:
    def test_list_all(self, dao: QueueDaoMock):
        assert len(list(dao.list())) == 2

    def test_filter_archive(self, dao: QueueDaoMock):
        reqs = list(dao.list(request_type=RequestType.ARCHIVE))
        assert len(reqs) == 1
        assert reqs[0].request_type is RequestType.ARCHIVE
        assert reqs[0].vid is None

    def test_filter_retrieve(self, dao: QueueDaoMock):
        reqs = list(dao.list(request_type=RequestType.RETRIEVE))
        assert len(reqs) == 1
        assert reqs[0].vid == "V00001"


class TestSummary:
    def test_summary_static_helper(self, dao: QueueDaoMock):
        reqs = list(dao.list(request_type=RequestType.RETRIEVE))
        summaries = QueueDaoMock.summary(reqs, group_by="tape_pool_name")
        assert len(summaries) == 1
        summary = summaries[0]
        assert summary.group_by == "tape_pool_name"
        assert summary.group_value == "tp_ci"
        assert summary.queued_file_count == 4
        assert summary.tapes_count == 1

    def test_summary_rejects_mixed_request_types(self, dao: QueueDaoMock):
        with pytest.raises(ValueError, match="must all be archive queues, or all retrieve queues"):
            QueueDaoMock.summary(list(dao.list()), group_by="tape_pool_name")

    def test_summary_empty(self, dao: QueueDaoMock):
        assert QueueDaoMock.summary([], group_by="tape_pool_name") == []

    def test_summary_rejects_unknown_fields(self):
        group_by: Any = "vid"
        with pytest.raises(ValueError, match="expected one of tape_pool_name, "):
            QueueDaoMock.summary([], group_by=group_by)


def _queue(request_type: RequestType, tape_pool_name: str, vid: str | None = None, *, files: int = 1) -> Queue:
    return Queue(
        request_type=request_type,
        tape_pool_name=tape_pool_name,
        vid=vid,
        virtual_organization_name="vo",
        logical_library_name="ll",
        queued_file_count=files,
        queued_byte_count=files * 10,
        oldest_age=timedelta(0),
        priority=1,
        min_age=timedelta(0),
        mount_count=0,
        transferred_file_count=0,
        transferred_byte_count=0,
        is_sleeping_for_space=False,
        sleep_start_time=None,
        scheduler_backend_name="test",
        tapes_file_count=0,
        tapes_byte_count=0,
        tapes_capacity=0,
    )


class TestSummaryOrder:
    def test_archive_groups_sorted_by_tapes_count(self):
        queues = [_queue(RequestType.ARCHIVE, "tp_b"), _queue(RequestType.ARCHIVE, "tp_a")]
        summaries = QueueDaoMock.summary(queues, group_by="tape_pool_name", order_by="tapes_count")
        assert all(s.tapes_count is None for s in summaries)
        # all the keys are equal (0): the sort is stable and keeps the grouping order
        assert [s.group_value for s in summaries] == ["tp_a", "tp_b"]

    def test_retrieve_groups_sorted_by_tapes_count(self):
        queues = [
            _queue(RequestType.RETRIEVE, "tp_a", "V1"),
            _queue(RequestType.RETRIEVE, "tp_a", "V2"),
            _queue(RequestType.RETRIEVE, "tp_b", "V3"),
        ]
        summaries = QueueDaoMock.summary(queues, group_by="tape_pool_name", order_by="tapes_count")
        assert [(s.group_value, s.tapes_count) for s in summaries] == [("tp_b", 1), ("tp_a", 2)]

    def test_default_order_is_queued_byte_count(self):
        queues = [
            _queue(RequestType.ARCHIVE, "tp_big", files=5),
            _queue(RequestType.ARCHIVE, "tp_small", files=1),
        ]
        summaries = QueueDaoMock.summary(queues, group_by="tape_pool_name")
        assert [s.group_value for s in summaries] == ["tp_small", "tp_big"]

    @pytest.mark.parametrize("order_by", ["min_age", "oldest_age"])
    def test_sorts_by_age_with_a_zero_age(self, order_by: OrderBy):
        queues = [
            replace(_queue(RequestType.ARCHIVE, "tp_old"), min_age=timedelta(hours=1), oldest_age=timedelta(hours=1)),
            _queue(RequestType.ARCHIVE, "tp_new"),  # both ages zero
        ]
        summaries = QueueDaoMock.summary(queues, group_by="tape_pool_name", order_by=order_by)
        assert [s.group_value for s in summaries] == ["tp_new", "tp_old"]
