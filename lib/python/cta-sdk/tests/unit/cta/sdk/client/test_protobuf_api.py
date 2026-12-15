# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import logging
from pathlib import Path

import pytest
from cta.sdk.client.grpc.models import WorkflowConfig
from cta.sdk.client.grpc.protobuf_api import build_metadata


def test_token_is_sent_but_not_logged(tmp_path: Path, caplog: pytest.LogCaptureFixture):
    token_file = tmp_path / "token"
    token_file.write_text("s3cret-token\n")

    with caplog.at_level(logging.DEBUG):
        metadata = build_metadata(WorkflowConfig(jwt_token_file=token_file))

    assert metadata == [("authorization", "Bearer s3cret-token")]
    assert f"JWT from {token_file}" in caplog.text
    assert "s3cret-token" not in caplog.text


def test_no_metadata_without_a_token():
    assert build_metadata(WorkflowConfig()) == []


def test_empty_token_file_is_reported(tmp_path: Path, caplog: pytest.LogCaptureFixture):
    token_file = tmp_path / "token"
    token_file.write_text("\n")

    assert build_metadata(WorkflowConfig(jwt_token_file=token_file)) == []
    assert f"{token_file} is empty" in caplog.text
