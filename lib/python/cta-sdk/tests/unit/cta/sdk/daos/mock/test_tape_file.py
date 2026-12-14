# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import pytest
from cta.sdk.daos.mock import TapeFileDaoMock
from cta.sdk.daos.mock._handler import CtaMockHandler
from cta.sdk.exceptions import BackendError, ResourceNotFoundError


@pytest.fixture
def dao(handler: CtaMockHandler) -> TapeFileDaoMock:
    return TapeFileDaoMock(handler)


class TestGetAllCopies:
    def test_by_archive_id(self, dao: TapeFileDaoMock):
        # archive 100 has two seeded copies (V00001/fseq1 and V00002/fseq2).
        copies = dao.get_all_copies(100)
        assert {(c.tape_file.vid, c.tape_file.fseq) for c in copies} == {("V00001", 1), ("V00002", 2)}

    def test_by_disk_file(self, dao: TapeFileDaoMock):
        copies = dao.get_all_copies("df100", "instance_ci")
        assert len(copies) == 2

    def test_unknown_archive_id_raises(self, dao: TapeFileDaoMock):
        with pytest.raises(ResourceNotFoundError):
            dao.get_all_copies(999)

    def test_disk_file_id_without_instance_raises(self, dao: TapeFileDaoMock):
        with pytest.raises(TypeError):
            dao.get_all_copies("df100")


class TestGet:
    def test_by_archive_id_and_vid(self, dao: TapeFileDaoMock):
        tape_file = dao.get(100, vid="V00002")
        assert tape_file.tape_file.fseq == 2

    def test_by_disk_file_and_vid(self, dao: TapeFileDaoMock):
        tape_file = dao.get("df100", "instance_ci", vid="V00001")
        assert tape_file.tape_file.fseq == 1

    def test_missing_raises(self, dao: TapeFileDaoMock):
        with pytest.raises(ResourceNotFoundError):
            dao.get(100, vid="V99999")


class TestList:
    def test_list_by_vid(self, dao: TapeFileDaoMock):
        vids = {tf.archive_file.archive_id for tf in dao.list(vid="V00001")}
        # archive 100 (copy) and 101 (single) both sit on V00001.
        assert vids == {100, 101}

    def test_list_by_disk_file_ids(self, dao: TapeFileDaoMock):
        results = list(dao.list(disk_file_ids=["df100", "df101"], disk_instance_name="instance_ci"))
        assert {(tf.archive_file.archive_id, tf.tape_file.vid) for tf in results} == {
            (100, "V00001"),
            (100, "V00002"),
            (101, "V00001"),
        }

    def test_list_combines_filters(self, dao: TapeFileDaoMock):
        results = list(dao.list(vid="V00002", disk_file_ids=["df100", "df101"], disk_instance_name="instance_ci"))
        assert [(tf.archive_file.archive_id, tf.tape_file.vid) for tf in results] == [(100, "V00002")]

    def test_list_requires_a_filter(self, dao: TapeFileDaoMock):
        with pytest.raises(BackendError):
            list(dao.list())

    def test_list_disk_file_ids_require_instance(self, dao: TapeFileDaoMock):
        with pytest.raises(BackendError):
            list(dao.list(disk_file_ids=["df100"]))


class TestDelete:
    def test_delete_multi_copy_file(self, dao: TapeFileDaoMock):
        dao.delete(100, vid="V00001", reason="drop one copy")
        assert {c.tape_file.vid for c in dao.get_all_copies(100)} == {"V00002"}
