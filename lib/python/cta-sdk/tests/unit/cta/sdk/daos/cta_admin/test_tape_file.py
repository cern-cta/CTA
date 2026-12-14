# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from cta.sdk.daos.cta_admin import TapeFileDaoCtaAdmin
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.daos.protocols import TapeFileDao
from cta.sdk.models import ArchiveFile, Checksum, ChecksumAlgorithm, DiskFile, File, Owner, TapeFile

Dao = tuple[TapeFileDao, MagicMock]


@pytest.fixture(scope="module")
def raw_data() -> str:
    return (Path(__file__).parent / "data" / "tape_files.jsonl").read_text()


@pytest.fixture(scope="module")
def ref_obj() -> File:
    return File(
        archive_file=ArchiveFile(
            archive_id=4303580667,
            storage_class_name="digital_memory",
            creation_time=datetime(2023, 2, 23, 15, 37, 50, tzinfo=UTC),
            size=5,
            checksums=[Checksum(ChecksumAlgorithm.ADLER32, "058801ab")],
        ),
        tape_file=TapeFile(vid="I72052", copy_number=1, block_id=0, fseq=1),
        disk_file=DiskFile(
            id="4296353178",
            disk_instance_name="eosctapublicpps",
            path="",
            owner=Owner(uid=104039, gid=2766),
        ),
    )


class TestTapeFileDaoCtaAdmin:
    @pytest.fixture(autouse=True)
    def set_cta_admin_wrapper(self, mock_wrapper: tuple[CtaAdminWrapper, tuple[MagicMock, MagicMock]]):
        self.manager = TapeFileDaoCtaAdmin(mock_wrapper[0])
        self.mock_run = mock_wrapper[1][0]
        self.mock_stream_run = mock_wrapper[1][1]

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(0, 1)}], indirect=True)
    def test_get_command(self, ref_obj: File):
        return_obj = self.manager.get(4303580667, vid="I72052")

        self.mock_run.assert_called_once_with(
            ["cta-admin", "--jsonl", "tapefile", "ls", "--id", "4303580667", "--vid", "I72052"]
        )

        return_obj = self.manager.get("4296353178", "eosctaatlaspps", vid="L85033")
        self.mock_run.assert_called_with(
            [
                "cta-admin",
                "--jsonl",
                "tapefile",
                "ls",
                "--diskfileid",
                "4296353178",
                "--instance",
                "eosctaatlaspps",
                "--vid",
                "L85033",
            ]
        )

        assert asdict(return_obj) == asdict(ref_obj)

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(0, 2)}], indirect=True)
    def test_get_all_copies_command(self, ref_obj: File):
        return_obj = self.manager.get_all_copies(4303580667)

        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "tapefile", "ls", "--id", "4303580667"])
        assert len(return_obj) == 2
        assert return_obj[0] == ref_obj
        # equality only compares the key (archive id, vid, fseq)
        assert [file.tape_file.copy_number for file in return_obj] == [1, 2]

    @pytest.mark.parametrize("args", [("disk_file_id",), (4303580667, "eos"), (True,), ()])
    def test_bad_file_identity_raises_before_sending(self, args: tuple[Any, ...]):
        with pytest.raises(TypeError):
            self.manager.get_all_copies(*args)
        with pytest.raises(TypeError):
            self.manager.get(*args, vid="I72052")
        with pytest.raises(TypeError):
            self.manager.delete(*args, vid="I72052", reason="test")
        self.mock_run.assert_not_called()

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_list_command(self):
        return_objs = list(
            self.manager.list(
                vid="I72052",
            )
        )
        self.mock_stream_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "tapefile",
                "ls",
                "--vid",
                "I72052",
            ]
        )
        assert len(return_objs) == 3

    def test_list_with_disk_file_ids(self):
        # An EOS file ID (given twice) and a dCache PNFS ID: one `--diskfileid` command per distinct ID
        pnfs_id = "0000A1B2C3D4E5F60718293A4B5C6D7E8F90"
        list(
            self.manager.list(
                vid="I72052", disk_file_ids=["4296353178", pnfs_id, "4296353178"], disk_instance_name="eos"
            )
        )

        base = ["cta-admin", "--jsonl", "tapefile", "ls", "--vid", "I72052", "--instance", "eos", "--diskfileid"]
        assert [c.args[0] for c in self.mock_stream_run.call_args_list] == [[*base, "4296353178"], [*base, pnfs_id]]

    def test_list_with_no_disk_file_ids_sends_nothing(self):
        assert list(self.manager.list(disk_file_ids=[], disk_instance_name="eos")) == []
        self.mock_stream_run.assert_not_called()

    def test_delete_command(self):
        self.manager.delete(4303580667, vid="I72052", reason="test")

        self.mock_run.assert_called_once_with(
            ["cta-admin", "--jsonl", "tapefile", "rm", "--id", "4303580667", "--vid", "I72052", "--reason", "test"]
        )

        self.manager.delete("4296353178", "eosctaatlaspps", vid="L85033", reason="test")
        self.mock_run.assert_called_with(
            [
                "cta-admin",
                "--jsonl",
                "tapefile",
                "rm",
                "--diskfileid",
                "4296353178",
                "--instance",
                "eosctaatlaspps",
                "--vid",
                "L85033",
                "--reason",
                "test",
            ]
        )


def test_keeps_every_checksum(raw_data: str):
    record = json.loads(raw_data.splitlines()[0])
    record["af"]["checksum"].append({"type": "CRC32C", "value": "0a0b0c0d"})

    tape_file = TapeFileDaoCtaAdmin.raw_data_to_resource(record)

    assert tape_file.archive_file.checksums == [
        Checksum(ChecksumAlgorithm.ADLER32, "058801ab"),
        Checksum(ChecksumAlgorithm.CRC32C, "0a0b0c0d"),
    ]
