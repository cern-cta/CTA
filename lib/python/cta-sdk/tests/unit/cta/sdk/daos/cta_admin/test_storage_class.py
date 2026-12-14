# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from cta.sdk.daos.cta_admin import StorageClassDaoCtaAdmin
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.exceptions import ResourceNotFoundError
from cta.sdk.models import EntryLog, Metadata, StorageClass

Dao = tuple[StorageClassDaoCtaAdmin, MagicMock]


@pytest.fixture(scope="module")
def raw_data() -> str:
    return (Path(__file__).parent / "data" / "storage_classes.jsonl").read_text()


@pytest.fixture(scope="module")
def ref_obj() -> StorageClass:
    return StorageClass(
        name="atlaspps",
        virtual_organization_name="ATLAS",
        replica_count=1,
        metadata=Metadata(
            creation=EntryLog("jleduc", "eosctafst0017.cern.ch", datetime(2020, 6, 29, 20, 57, 13, tzinfo=UTC)),
            update=EntryLog("jleduc", "eosctafst0017.cern.ch", datetime(2020, 6, 29, 20, 57, 13, tzinfo=UTC)),
            comment="atlaspps storage class on physical tapes",
        ),
    )


class TestStorageClassDaoCtaAdmin:
    @pytest.fixture(autouse=True)
    def set_cta_admin_wrapper(self, mock_wrapper: tuple[CtaAdminWrapper, tuple[MagicMock, MagicMock]]):
        self.manager = StorageClassDaoCtaAdmin(mock_wrapper[0])
        self.mock_run = mock_wrapper[1][0]
        self.mock_stream_run = mock_wrapper[1][1]

    def test_delete_command(self):
        self.manager.delete("test_sc")
        self.mock_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "storageclass",
                "rm",
                "--name",
                "test_sc",
            ]
        )

    def test_create_command(self):
        self.manager.create("test_sc", virtual_organization_name="test_vo", replica_count=2, comment="test_comment")
        self.mock_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "storageclass",
                "add",
                "--name",
                "test_sc",
                "--virtualorganisation",
                "test_vo",
                "--numberofcopies",
                "2",
                "--comment",
                "test_comment",
            ]
        )

    def test_update_command(self):
        self.manager.update("test_sc", virtual_organization_name="test_vo", replica_count=1, comment="new_comment")

        self.mock_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "storageclass",
                "ch",
                "--name",
                "test_sc",
                "--virtualorganisation",
                "test_vo",
                "--numberofcopies",
                "1",
                "--comment",
                "new_comment",
            ]
        )

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_get_command(self, ref_obj: StorageClass):
        return_obj = self.manager.get("atlaspps")
        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "storageclass", "ls"])
        assert asdict(return_obj) == asdict(ref_obj)

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_get_unknown_name_raises(self):
        with pytest.raises(ResourceNotFoundError):
            self.manager.get("missing")

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_list_command(self):
        return_objs = list(self.manager.list())
        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "storageclass", "ls"])
        assert len(return_objs) == 3

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(0, 1)}], indirect=True)
    def test_list_by_vid_command(self, ref_obj: StorageClass):
        return_objs = list(self.manager.list(vid="V01007"))
        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "storageclass", "ls", "--vid", "V01007"])
        assert [asdict(obj) for obj in return_objs] == [asdict(ref_obj)]
