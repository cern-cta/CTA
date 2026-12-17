# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import replace
from datetime import timedelta

import pytest
from cta.sdk.daos.mock import RecycleBinTapeFileDaoMock, TapeFileDaoMock
from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.exceptions import BackendError, ResourceNotFoundError, UserError

from .conftest import SEED_UPDATE_TIME


@pytest.fixture
def dao(handler: CtaMockHandler) -> RecycleBinTapeFileDaoMock:
    return RecycleBinTapeFileDaoMock(handler)


class TestGetAllCopies:
    def test_by_archive_id(self, dao: RecycleBinTapeFileDaoMock):
        copies = dao.get_all_copies(200)
        assert len(copies) == 1
        assert copies[0].deletion_reason == "user delete"

    def test_by_disk_file(self, dao: RecycleBinTapeFileDaoMock):
        assert len(dao.get_all_copies("df200", "instance_ci")) == 1

    def test_unknown_raises(self, dao: RecycleBinTapeFileDaoMock):
        with pytest.raises(ResourceNotFoundError):
            dao.get_all_copies(999)


class TestGet:
    def test_by_archive_id_and_vid(self, dao: RecycleBinTapeFileDaoMock):
        recycled = dao.get(200, vid="V00001")
        assert recycled.virtual_organization_name == "vo_ci"

    def test_missing_raises(self, dao: RecycleBinTapeFileDaoMock):
        with pytest.raises(ResourceNotFoundError):
            dao.get(200, vid="V99999")


class TestList:
    def test_list_by_vid(self, dao: RecycleBinTapeFileDaoMock):
        assert len(list(dao.list(vid="V00001"))) == 1

    def test_list_by_vo(self, dao: RecycleBinTapeFileDaoMock):
        assert len(list(dao.list(virtual_organization_name="vo_ci"))) == 1

    def test_list_by_vo_no_match(self, dao: RecycleBinTapeFileDaoMock):
        assert list(dao.list(virtual_organization_name="other")) == []

    def test_list_min_deletion_time_datetime(self, dao: RecycleBinTapeFileDaoMock):
        assert len(list(dao.list(vid="V00001", min_deletion_time=SEED_UPDATE_TIME - timedelta(days=1)))) == 1
        assert list(dao.list(vid="V00001", min_deletion_time=SEED_UPDATE_TIME + timedelta(days=1))) == []

    def test_list_max_deletion_time_epoch(self, dao: RecycleBinTapeFileDaoMock):
        before = int((SEED_UPDATE_TIME - timedelta(days=1)).timestamp())
        assert list(dao.list(vid="V00001", max_deletion_time=before)) == []

    def test_list_by_deletion_time_alone(self, dao: RecycleBinTapeFileDaoMock):
        assert len(list(dao.list(min_deletion_time=0))) == 1

    def test_list_by_disk_file_ids_without_instance(self, dao: RecycleBinTapeFileDaoMock):
        assert len(list(dao.list(disk_file_ids=["df200"]))) == 1
        assert list(dao.list(disk_file_ids=["df200"], disk_instance_name="other")) == []

    def test_list_by_archive_id(self, dao: RecycleBinTapeFileDaoMock):
        assert len(list(dao.list(archive_id=200))) == 1
        assert list(dao.list(archive_id=999)) == []

    def test_list_by_copy_number(self, dao: RecycleBinTapeFileDaoMock):
        assert len(list(dao.list(archive_id=200, copy_number=1))) == 1
        assert list(dao.list(archive_id=200, copy_number=2)) == []

    def test_list_requires_a_filter(self, dao: RecycleBinTapeFileDaoMock):
        with pytest.raises(BackendError):
            list(dao.list())

    def test_list_copy_number_alone_is_not_a_filter(self, dao: RecycleBinTapeFileDaoMock):
        with pytest.raises(BackendError):
            list(dao.list(copy_number=1))


class TestRestore:
    def test_file_is_attached_to_the_given_disk_file(self, handler: CtaMockHandler, dao: RecycleBinTapeFileDaoMock):
        file = dao.get(200, vid="V00001").file
        file = replace(file, disk_file=replace(file.disk_file, id="new"))
        dao.restore(file)
        assert list(dao.list(archive_id=200)) == []
        assert TapeFileDaoMock(handler).get("new", "instance_ci", vid="V00001") == file

    def test_unknown_raises(self, dao: RecycleBinTapeFileDaoMock):
        file = dao.get(200, vid="V00001").file
        dao.restore(file)
        with pytest.raises(UserError):
            dao.restore(file)
