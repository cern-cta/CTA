# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from cta.sdk.daos.cta_admin import RecycleBinTapeFileDaoCtaAdmin
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import RecycleBinTapeFileDao
from cta.sdk.models import ArchiveFile, Checksum, ChecksumAlgorithm, DiskFile, File, Owner, RecycleBinTapeFile, TapeFile

Dao = tuple[RecycleBinTapeFileDao, MagicMock]


@pytest.fixture(scope="module")
def raw_data() -> str:
    return (Path(__file__).parent / "data" / "recycle_bin_tape_files.jsonl").read_text()


@pytest.fixture(scope="module")
def ref_obj() -> RecycleBinTapeFile:
    return RecycleBinTapeFile(
        file=File(
            archive_file=ArchiveFile(
                archive_id=4302486079,
                storage_class_name="ftstest_IBM1L9",
                creation_time=datetime(2022, 10, 28, 15, 39, 46, tzinfo=UTC),
                size=1024000,
                checksums=[Checksum(ChecksumAlgorithm.ADLER32, "1184ddbc")],
            ),
            tape_file=TapeFile(vid="L85033", copy_number=1, block_id=13000383, fseq=1000032),
            disk_file=DiskFile(
                id="4301523000",
                disk_instance_name="eosctaatlaspps",
                path="/eos/ctaatlaspps/ftstest/IBM1L9/ftstest1/1/test01000001",
                owner=Owner(uid=89952, gid=2766),
            ),
        ),
        disk_file_id_when_deleted="4301523000",
        deletion_time=datetime(2023, 3, 26, 20, 56, 42, tzinfo=UTC),
        deletion_reason="File deleted by fts3ops from the eosctaatlaspps instance",
        virtual_organization_name="IT",
    )


class TestRecycleBinTapeFileDaoCtaAdmin:
    @pytest.fixture(autouse=True)
    def set_cta_admin_wrapper(self, mock_wrapper: tuple[CtaAdminWrapper, tuple[MagicMock, MagicMock]]):
        self.manager = RecycleBinTapeFileDaoCtaAdmin(mock_wrapper[0])
        self.mock_run = mock_wrapper[1][0]
        self.mock_stream_run = mock_wrapper[1][1]

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(0, 1)}], indirect=True)
    def test_get_command(self, ref_obj: RecycleBinTapeFile):
        return_obj = self.manager.get(4302486079, vid="L85033")

        self.mock_run.assert_called_once_with(
            ["cta-admin", "--jsonl", "recycletf", "ls", "--id", "4302486079", "--vid", "L85033"]
        )

        return_obj = self.manager.get("4302486079", "eosctaatlaspps", vid="L85033")
        self.mock_run.assert_called_with(
            [
                "cta-admin",
                "--jsonl",
                "recycletf",
                "ls",
                "--diskfileid",
                "4302486079",
                "--instance",
                "eosctaatlaspps",
                "--vid",
                "L85033",
            ]
        )

        assert asdict(return_obj) == asdict(ref_obj)

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(0, 2)}], indirect=True)
    def test_get_all_copies_command(self, ref_obj: RecycleBinTapeFile):
        return_obj = self.manager.get_all_copies(4302486079)

        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "recycletf", "ls", "--id", "4302486079"])
        assert len(return_obj) == 2
        assert return_obj[0] == ref_obj
        # equality only compares the key (archive id, vid, fseq)
        assert [recycled.file.tape_file.copy_number for recycled in return_obj] == [1, 2]
        assert return_obj[0].disk_file_id_when_deleted == ref_obj.disk_file_id_when_deleted

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_list_command(self):
        return_objs = list(
            self.manager.list(
                vid="L85033",
                min_deletion_time=datetime(2000, 1, 1, tzinfo=UTC),
                max_deletion_time=datetime(2025, 1, 1, tzinfo=UTC),
                virtual_organization_name="IT",
            )
        )
        self.mock_stream_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "recycletf",
                "ls",
                "--vid",
                "L85033",
                "--virtualorganisation",
                "IT",
                "--logunixtimemin",
                "946684800",
                "--logunixtimemax",
                "1735689600",
            ]
        )
        assert len(return_objs) == 3

    def test_list_by_archive_id_and_copy_number(self):
        list(self.manager.list(archive_id=4302486079, copy_number=2))

        self.mock_stream_run.assert_called_once_with(
            ["cta-admin", "--jsonl", "recycletf", "ls", "--id", "4302486079", "--copynb", "2"]
        )

    def test_list_with_disk_file_ids(self):
        list(self.manager.list(disk_file_ids=["31", "4296353178"], virtual_organization_name="IT"))

        base = ["cta-admin", "--jsonl", "recycletf", "ls", "--virtualorganisation", "IT", "--diskfileid"]
        assert [c.args[0] for c in self.mock_stream_run.call_args_list] == [[*base, "31"], [*base, "4296353178"]]
