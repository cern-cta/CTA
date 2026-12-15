# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Tests for the custom formatters of the CTA SDK models."""

from datetime import UTC, datetime

import pytest
from cta.cli.display.formatters import DataClassFormatterProvider, DataClassProtocol
from cta.cli.display.printers import print_dataclasses  # also registers the custom formatters
from cta.sdk.models import (
    ArchiveFile,
    DiskFile,
    FailedRequest,
    FailedRequestDiskFile,
    File,
    Owner,
    QueueSummary,
    RecycleBinTapeFile,
    RequestType,
    TapeFile,
)

FILE = File(
    archive_file=ArchiveFile(4299888572, "sc_ci", datetime(2024, 1, 1, tzinfo=UTC), 1024, []),
    tape_file=TapeFile(vid="V00001", copy_number=1, block_id=10, fseq=1),
    disk_file=DiskFile(id="df1", disk_instance_name="instance_ci", path="/eos/ci/df1", owner=Owner(1000, 1000)),
)


def table_row(obj: DataClassProtocol) -> dict[str, str]:
    """Return the cells of the table row of `obj`, by header."""
    formatter = DataClassFormatterProvider.get(type(obj))
    headers = [header.plain for header in formatter.table_headers(obj)]
    return dict(zip(headers, (value.plain for value in formatter.table_entry(obj)), strict=True))


class TestQueueSummaryFormatter:
    def test_group_value_column_is_named_after_the_grouping_field(self):
        summary = QueueSummary("virtual_organization_name", "vo_ci", queued_file_count=3)
        formatter = DataClassFormatterProvider.get(QueueSummary)

        headers = [header.plain for header in formatter.table_headers(summary)]
        entry = formatter.table_entry(summary)

        assert headers[0] == "VO"
        assert entry[0].plain == "vo_ci"

    def test_summaries_are_printed(self, capsys: pytest.CaptureFixture[str]):
        print_dataclasses([QueueSummary("tape_pool_name", "tp_ci"), QueueSummary("tape_pool_name", "tp_other")])

        out = capsys.readouterr().out
        assert "TAPE_POOL" in out
        assert "tp_other" in out


class TestFailedRequestFormatter:
    def test_archive_file_columns_are_shown(self):
        failed_request = FailedRequest(
            id="fr1",
            request_type=RequestType.ARCHIVE,
            requester_name="alice",
            requester_group="atlas",
            archive_file=ArchiveFile(4299888572, "sc_ci", datetime(2024, 1, 1, tzinfo=UTC), 1024, []),
            disk_file=FailedRequestDiskFile("instance_ci", "df1", "/eos/ci/df1"),
            tape_file=None,
            tape_pool_name="tp_ci",
            total_retries=3,
            logs=["first failure", "second failure"],
        )
        formatter = DataClassFormatterProvider.get(FailedRequest)

        headers = [header.plain for header in formatter.table_headers(failed_request)]
        entry = dict(zip(headers, (value.plain for value in formatter.table_entry(failed_request)), strict=True))

        assert entry["ARCHIVE_ID"] == "4299888572"
        assert entry["STORAGE_CLASS"] == "sc_ci"
        assert entry["LOGS"] == "first failure\nsecond failure"


class TestFileFormatters:
    def test_file_columns_are_labelled_by_their_field(self):
        row = table_row(FILE)

        assert row["ARCHIVE_ID"] == "4299888572"
        assert row["VID"] == "V00001"
        assert row["FSEQ"] == "1"

    def test_recycle_bin_tape_file_shows_the_columns_of_its_file(self):
        recycled = RecycleBinTapeFile(FILE, "df1", datetime(2024, 6, 1, tzinfo=UTC), "user delete", "vo_ci")

        row = table_row(recycled)

        assert row["ARCHIVE_ID"] == "4299888572"
        assert row["VID"] == "V00001"
