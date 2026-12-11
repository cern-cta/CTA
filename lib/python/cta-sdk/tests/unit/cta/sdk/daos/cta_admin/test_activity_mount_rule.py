# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from cta.sdk.daos.cta_admin import ActivityMountRuleDaoCtaAdmin
from cta.sdk.daos.cta_admin._wrapper import CtaAdminWrapper
from cta.sdk.models import ActivityMountRule, EntryLog, Metadata


@pytest.fixture(scope="module")
def raw_data() -> str:
    return (Path(__file__).parent / "data" / "activity_mount_rules.jsonl").read_text()


@pytest.fixture(scope="module")
def ref_obj() -> ActivityMountRule:
    return ActivityMountRule(
        user_name="ctaops",
        disk_instance_name="eosctaatlaspps",
        regex=r"^Julien is Staging$",
        mount_policy_name="express",
        metadata=Metadata(
            creation=EntryLog("jleduc", "ctapreproductionfrontend11", datetime(2025, 4, 8, 11, 36, 43, tzinfo=UTC)),
            update=EntryLog("jleduc", "ctapreproductionfrontend11", datetime(2025, 4, 8, 11, 36, 43, tzinfo=UTC)),
            comment="preproduction activity with spaces and case mix",
        ),
    )


class TestActivityMountRuleDaoCtaAdmin:
    @pytest.fixture(autouse=True)
    def set_cta_admin_wrapper(self, mock_wrapper: tuple[CtaAdminWrapper, tuple[MagicMock, MagicMock]]):
        self.manager = ActivityMountRuleDaoCtaAdmin(mock_wrapper[0])
        self.mock_run = mock_wrapper[1][0]
        self.mock_stream_run = mock_wrapper[1][1]

    def test_create_command(self):
        self.manager.create("ctaops", "eosctaatlaspps", r".*", mount_policy_name="express", comment="for the tests")
        self.mock_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "activitymountrule",
                "add",
                "--name",
                "ctaops",
                "--instance",
                "eosctaatlaspps",
                "--activityregex",
                ".*",
                "--mountpolicy",
                "express",
                "--comment",
                "for the tests",
            ]
        )

    def test_delete_command(self):
        self.manager.delete("ctaops", "eosctaatlaspps", r".*")
        self.mock_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "activitymountrule",
                "rm",
                "--name",
                "ctaops",
                "--instance",
                "eosctaatlaspps",
                "--activityregex",
                ".*",
            ]
        )

    def test_update_command(self):
        self.manager.update("ctaops", "eosctaatlaspps", r".*", mount_policy_name="new_mp", comment="New comment")
        self.mock_run.assert_called_once_with(
            [
                "cta-admin",
                "--jsonl",
                "activitymountrule",
                "ch",
                "--name",
                "ctaops",
                "--instance",
                "eosctaatlaspps",
                "--activityregex",
                ".*",
                "--mountpolicy",
                "new_mp",
                "--comment",
                "New comment",
            ]
        )

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_get_command(self, ref_obj: ActivityMountRule):
        return_obj = self.manager.get("ctaops", "eosctaatlaspps", r"^Julien is Staging$")
        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "activitymountrule", "ls"])
        assert asdict(return_obj) == asdict(ref_obj)

    @pytest.mark.parametrize("mock_wrapper", [{"stdout": slice(None)}], indirect=True)
    def test_list_command(self):
        return_objs = list(self.manager.list())
        self.mock_run.assert_called_once_with(["cta-admin", "--jsonl", "activitymountrule", "ls"])
        assert len(return_objs) == 3
