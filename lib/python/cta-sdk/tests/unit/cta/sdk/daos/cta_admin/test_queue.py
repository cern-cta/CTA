# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from cta.sdk.daos.cta_admin import QueueDaoCtaAdmin
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.models import Queue, QueueSummary, RequestType

Dao = tuple[QueueDaoCtaAdmin, MagicMock]


@pytest.fixture(scope="module")
def raw_data() -> str:
    return (Path(__file__).parent / "data" / "requests.jsonl").read_text()


@pytest.fixture(scope="module")
def ref_obj() -> Queue:
    return Queue(
        request_type=RequestType.ARCHIVE,
        tape_pool_name="backup_HDFS",
        vid=None,
        virtual_organization_name="BACKUP_HDFS",
        logical_library_name="",
        queued_file_count=9,
        queued_byte_count=13719009715,
        oldest_age=timedelta(seconds=1563),
        priority=250,
        min_age=timedelta(seconds=14400),
        mount_count=0,
        transferred_file_count=0,
        transferred_byte_count=0,
        is_sleeping_for_space=False,
        sleep_start_time=None,
        scheduler_backend_name="cephUser",
        tapes_byte_count=121932120767281,
        tapes_file_count=3618,
        tapes_capacity=121000000000000,
    )


class TestRequestDaoCtaAdmin:
    @pytest.fixture(autouse=True)
    def set_cta_admin_wrapper(self, mock_wrapper: tuple[CtaAdminWrapper, tuple[MagicMock, MagicMock]]):
        self.manager = QueueDaoCtaAdmin(mock_wrapper[0])
        self.mock_run = mock_wrapper[1][0]
        self.mock_stream_run = mock_wrapper[1][1]

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_list_command(self, ref_obj: Queue):
        return_objs = list(self.manager.list(request_type=RequestType.ARCHIVE))
        self.mock_stream_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "showqueues",
            ]
        )
        assert len(return_objs) == 3
        assert asdict(return_objs[0]) == asdict(ref_obj)

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_summary_command(self):
        return_objs = self.manager.list(request_type=RequestType.ARCHIVE)

        summaries = QueueDaoCtaAdmin.summary(list(return_objs), "tape_pool_name", "queued_byte_count")

        # same input and expected values as `summary` in lib/rust/cta-model/src/scheduler/tests.rs
        assert len(summaries) == 2
        assert summaries[0].group_value == "vo_AMS"
        assert summaries[1] == QueueSummary(
            group_by="tape_pool_name",
            group_value="backup_HDFS",
            min_age=timedelta(seconds=14400),
            oldest_age=timedelta(seconds=7945),
            queued_file_count=11,
            queued_byte_count=13719010203,
            mount_count=0,
            transferred_file_count=0,
            transferred_byte_count=0,
            tapes_count=None,
            tapes_file_count=8322890,
            tapes_byte_count=18679761883902038,
            tapes_capacity=12397000000000000,
            highest_priority=250,
        )
