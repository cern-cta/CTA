# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from cta.sdk.daos.cta_admin import FailedRequestDaoCtaAdmin
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.models import (
    ArchiveFile,
    Checksum,
    ChecksumAlgorithm,
    FailedRequest,
    FailedRequestDiskFile,
    FailedRequestSummary,
    RequestType,
    TapeFile,
)

Dao = tuple[FailedRequestDaoCtaAdmin, MagicMock]


@pytest.fixture(scope="module")
def raw_data() -> str:
    return (Path(__file__).parent / "data" / "failed_requests.jsonl").read_text()


@pytest.fixture(scope="module")
def ref_obj() -> FailedRequest:
    return FailedRequest(
        id="RetrieveRequest-Frontend-ctapreproductionfrontend11.cern.ch-3560801-20250611-12:55:20-0-3",
        request_type=RequestType.RETRIEVE,
        requester_name="ctaops",
        requester_group="adm",
        archive_file=ArchiveFile(
            archive_id=4299888572,
            storage_class_name="",
            creation_time=datetime(2025, 6, 11, 14, 46, 11, tzinfo=UTC),
            size=1024000,
            checksums=[],
        ),
        disk_file=FailedRequestDiskFile(
            disk_instance_name="",
            id="",
            path="/eos/ctaatlaspps/ftstest/IBM460/a75bd88e-8c11-4652-a672-b6a268968343/0/test00000005",
        ),
        tape_file=TapeFile(vid="I72509", copy_number=1, block_id=0, fseq=1),
        tape_pool_name="",
        total_retries=0,
        logs=[],
    )


class TestFailedRequestDaoCtaAdmin:
    @pytest.fixture(autouse=True)
    def set_cta_admin_wrapper(self, mock_wrapper: tuple[CtaAdminWrapper, tuple[MagicMock, MagicMock]]):
        self.manager = FailedRequestDaoCtaAdmin(mock_wrapper[0])
        self.mock_run = mock_wrapper[1][0]
        self.mock_stream_run = mock_wrapper[1][1]

    def test_delete_command(self):
        self.manager.delete("RetrieveRequest-Frontend-ctapreproductionfrontend11.cern.ch-3560801-20250611-12:55:20-0-3")
        self.mock_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "failedrequest",
                "rm",
                "--objectid",
                "RetrieveRequest-Frontend-ctapreproductionfrontend11.cern.ch-3560801-20250611-12:55:20-0-3",
            ]
        )

    @pytest.mark.parametrize(
        "mock_wrapper",
        [
            {
                "stdout": (
                    '{"requestType":"ARCHIVE_REQUEST","totalFiles":"0","totalSize":"0","schedule'
                    'rBackendName":"cephUser","instanceName":"preproduction"}\n{"requestType":"RE'
                    'TRIEVE_REQUEST","totalFiles":"51998","totalSize":"53241839472","schedulerBa'
                    'ckendName":"cephUser","instanceName":"preproduction"}\n{"requestType":"TOTAL'
                    '","totalFiles":"51998","totalSize":"53241839472","schedulerBackendName":"ce'
                    'phUser","instanceName":"preproduction"}\n'
                )
            }
        ],
        indirect=True,
    )
    def test_summary_command(self):
        return_obj = self.manager.summary()
        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "failedrequest", "ls", "--summary"])
        assert asdict(return_obj[0]) == asdict(FailedRequestSummary(RequestType.ARCHIVE, 0, 0, "cephUser"))

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_list_command(self, ref_obj: FailedRequest):
        return_objs = list(self.manager.list(request_type=RequestType.RETRIEVE, logs=True))
        self.mock_stream_run.assert_called_once_with(
            ["cta-admin", "--jsonl", "failedrequest", "ls", "--justretrieve", "--log"]
        )
        assert len(return_objs) == 3
        assert asdict(return_objs[0]) == asdict(ref_obj)


def test_archive_request_has_no_tape_copy(raw_data: str):
    record = json.loads(raw_data.splitlines()[0])
    record["requestType"] = "ARCHIVE_REQUEST"
    del record["tf"]

    failed_request = FailedRequestDaoCtaAdmin.raw_data_to_resource(record)

    assert failed_request.request_type is RequestType.ARCHIVE
    assert failed_request.tape_file is None


def test_checksum_blob_is_read_most_significant_first(raw_data: str):
    record = json.loads(raw_data.splitlines()[0])
    # The blob holds the Adler-32 0x1184ddbc least significant byte first, base64-encoded.
    record["af"]["csb"] = {"cs": [{"type": "ADLER32", "value": "vN2EEQ=="}]}

    failed_request = FailedRequestDaoCtaAdmin.raw_data_to_resource(record)

    assert failed_request.archive_file.checksums == [Checksum(ChecksumAlgorithm.ADLER32, "1184ddbc")]


def test_total_request_type_is_rejected(raw_data: str):
    record = json.loads(raw_data.splitlines()[0]) | {"requestType": "TOTAL"}
    with pytest.raises(KeyError):
        FailedRequestDaoCtaAdmin.raw_data_to_resource(record)


def test_missing_disk_file_has_an_empty_path(raw_data: str):
    record = json.loads(raw_data.splitlines()[0])
    del record["af"]["df"]
    assert FailedRequestDaoCtaAdmin.raw_data_to_resource(record).disk_file.path == ""
