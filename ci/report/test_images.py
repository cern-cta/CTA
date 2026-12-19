# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

from ci.checks.check_gitlab_ci_key_order import GitLabLoader
from ci.release.src.gitlab_api import GitLabAPIError
from ci.report import images, pipeline
from ci.report.images import MIB


def test_gate_covers_production_matrix_and_publication() -> None:
    build = Path(".gitlab/ci/build-image.gitlab-ci.yml")
    _, jobs = yaml.load_all(build.read_text(), Loader=GitLabLoader)
    targets = {name for row in jobs["build-cta-images"]["parallel"]["matrix"] for name in row["TARGET_NAME"]}
    required = jobs["check-image-sizes"]["needs"][0]["parallel"]["matrix"][0]["TARGET_NAME"]
    assert targets - {"cta-debug"} == set(required) == set(json.loads(images.BUDGETS.read_text()))
    release = Path(".gitlab/ci/release.gitlab-ci.yml")
    jobs = list(yaml.load_all(release.read_text(), Loader=GitLabLoader))[-1]
    for name in ("publish-images-private", "publish-images-public"):
        assert "check-image-sizes" in {item["job"] for item in jobs[name]["needs"]}


@pytest.fixture
def taped_metrics(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DOCKER_PIPELINE_REGISTRY_PREFIX", "cta/test")
    monkeypatch.setenv("CI_COMMIT_SHORT_SHA", "abc")
    monkeypatch.setenv("IMAGE_VARIANT", "el9")
    monkeypatch.setattr(images, "BUDGETS", Path("test.json"))
    images.BUDGETS.write_text('{"cta-taped": 2}')
    images.METRICS.mkdir()
    (images.METRICS / "cta-taped.digest").write_text("sha256:" + "a" * 64)
    (images.METRICS / "cta-taped.size").write_text("10 MB\n")


@pytest.mark.parametrize(("extra", "exit_code"), [(0, 0), (1, 1)])
def test_budget_boundary_preserves_report(taped_metrics: None, extra: int, exit_code: int) -> None:
    with patch.object(images, "manifest", return_value={"layers": [{"size": MIB}, {"size": MIB + extra}]}):
        assert images.main() == exit_code
    result = json.loads(images.RESULT.read_text())["images"]
    assert result["cta-taped"] == {"bytes": 2 * MIB + extra, "local": "10 MB", "budget_mib": 2}


def test_missing_budget_preserves_other_measurements(taped_metrics: None, capsys: pytest.CaptureFixture[str]) -> None:
    (images.METRICS / "cta-new.digest").write_text("sha256:" + "b" * 64)
    with patch.object(images, "manifest", return_value={"layers": [{"size": MIB}]}):
        assert images.main() == 1
    assert f"Missing budget for cta-new in {images.BUDGETS}" in capsys.readouterr().out
    assert set(json.loads(images.RESULT.read_text())["images"]) == {"cta-taped"}


def test_missing_measurement_fails(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CI_COMMIT_SHORT_SHA", "abc")
    monkeypatch.setenv("IMAGE_VARIANT", "el9")
    assert images.main() == 1


@pytest.mark.parametrize("size", [0, -1, "100", None])
def test_bad_layer_size_fails(size: object) -> None:
    with pytest.raises(ValueError, match="positive layer sizes"):
        images.layer_bytes({"layers": [{"size": size}]})


def test_registry_uses_pushed_digest(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DOCKER_PIPELINE_LOGIN_USERNAME", "runner")
    monkeypatch.setenv("DOCKER_PIPELINE_LOGIN_PASSWORD", "example")
    monkeypatch.setenv("CI_SERVER_URL", "https://gitlab.example")
    monkeypatch.setenv("DOCKER_IMAGE_REGISTRY", "registry.example")
    digest = "sha256:" + "a" * 64
    with patch.object(images, "registry_json", side_effect=[{"token": "temporary"}, {"layers": []}]) as request:
        images.manifest("cta/test", digest)
    request.assert_called_with("registry.example", f"/v2/cta/test/manifests/{digest}", "Bearer temporary")


def test_baseline_requires_matching_variant() -> None:
    api = MagicMock()
    api.get.return_value = {"variant": "el10"}
    assert pipeline.baseline(api, "release/6", "el9") is None
    api.get.assert_called_once_with("jobs/artifacts/release%2F6/raw/images.json", {"job": "check-image-sizes"})
    api.get.side_effect = GitLabAPIError("missing", 404)
    assert pipeline.baseline(api, "main", "el9") is None


def test_missing_artifact_preserves_other_checks() -> None:
    api = MagicMock()
    api.get_all.return_value = [{"id": i, "name": f"build-pipeline-images-local: [{i}]"} for i in range(3)]
    first = {"name": "build", "local": "1 GB"}
    last = {"name": "test", "local": "2 GB"}
    api.get.side_effect = [first, GitLabAPIError("missing", 404), last]
    assert pipeline.pipeline_images(api, 12) == [first, last]


@pytest.mark.parametrize(
    ("size", "status"), [(95, "✅ OK"), (105, "✅ OK"), (106, "⚠️ Growth"), (111, "❌ Over budget (+1.0 MiB)")]
)
def test_report_status(size: int, status: str) -> None:
    data = {"variant": "el9", "images": {"taped": {"bytes": size * MIB, "local": "200 MB", "budget_mib": 110}}}
    previous = {"commit": "abc", "images": {"taped": {"bytes": 100 * MIB}}}
    table = pipeline.image_table(data, previous)
    assert "| Target branch | Registry (compressed) | Change |" in table
    assert status in table
    assert f"{size - 100:+.1f} MiB" in table
    without_baseline = pipeline.image_table(data, None)
    assert without_baseline.startswith("### CTA images\n\n| Image | Registry (compressed) | Local | Budget | Status |")
    assert f"| `taped` | {size:.1f} MiB | 200 MB | 110 MiB |" in without_baseline
    assert "Growth" not in without_baseline


def test_small_overrun_is_visible() -> None:
    data = {"images": {"taped": {"bytes": MIB + 1, "local": "2 MB", "budget_mib": 1}}}
    assert "❌ Over budget (<0.1 MiB)" in pipeline.image_table(data, None)


def test_update_only_own_comment_and_ignore_stale_pipeline() -> None:
    api = MagicMock()
    api.authenticate.return_value = {"id": 42}
    api.get_all.return_value = [{"author": {"id": 1}, "body": pipeline.MARKER}]
    pipeline.publish(api, "123", 8, "result")
    note = api.post.call_args.kwargs["json"]
    api.get_all.return_value = [{"author": {"id": 42}, "id": 4, **note}]
    pipeline.publish(api, "123", 7, "old")
    api.put.assert_not_called()
    pipeline.publish(api, "123", 9, "updated")
    assert api.put.call_args.args == ("merge_requests/123/notes/4",)
    assert "updated" in api.put.call_args.kwargs["json"]["body"]
    api.post.assert_called_once()


@pytest.mark.parametrize(("merge_request", "baseline_error"), [(True, False), (True, True), (False, False)])
def test_report_includes_ci_images(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, merge_request: bool, baseline_error: bool
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CI_PIPELINE_ID", "12")
    monkeypatch.setenv("CI_PIPELINE_URL", "https://gitlab.example/12")
    monkeypatch.setenv("CI_JOB_URL", "https://gitlab.example/cta/-/jobs/34")
    monkeypatch.setenv("CI_PROJECT_URL", "https://gitlab.example/cta")
    monkeypatch.setenv("CI_COMMIT_SHA", "abcdef12" * 5)
    monkeypatch.setenv("CI_COMMIT_SHORT_SHA", "abcdef12")
    monkeypatch.delenv("CI_MERGE_REQUEST_IID", raising=False)
    check = {"name": "cta-ci-build.el9", "local": "3.12 GB"}
    if merge_request:
        monkeypatch.setenv("CI_PROJECT_ID", "1")
        monkeypatch.setenv("CI_SERVER_URL", "https://gitlab.example")
        monkeypatch.setenv("CI_API_TOKEN", "test")
        monkeypatch.setenv("CI_MERGE_REQUEST_IID", "2")
        monkeypatch.setenv("CI_MERGE_REQUEST_TARGET_BRANCH_NAME", "main")
        images.RESULT.write_text(
            json.dumps(
                {"variant": "el9", "images": {"cta-taped": {"bytes": 110 * MIB, "local": "300 MB", "budget_mib": 100}}}
            )
        )
    else:
        directory = Path("pipeline-images")
        directory.mkdir()
        (directory / "41.json").write_text(json.dumps({"name": "cta-ci-danger", "local": "105 MB"}))
        (directory / "42.json").write_text(json.dumps(check))
    with patch.object(pipeline, "GitLabAPI") as client:
        api = client.return_value
        api.get.side_effect = [
            GitLabAPIError("unavailable", 503)
            if baseline_error
            else {"variant": "el9", "commit": "abc", "images": {"cta-taped": {"bytes": 100 * MIB}}},
            check,
        ]
        api.get_all.side_effect = [[{"id": 42, "name": "build-pipeline-images-local: [platform, el9, build]"}], []]
        pipeline.main()
    report = pipeline.REPORT.read_text()
    assert report.startswith("## 📊 CTA pipeline report\n\n")
    assert report.endswith(
        "---\n\nGenerated by [`report-pipeline`](https://gitlab.example/cta/-/jobs/34) "
        "in [pipeline #12](https://gitlab.example/12) "
        f"for commit [`abcdef12`](https://gitlab.example/cta/-/commit/{'abcdef12' * 5}).\n"
    )
    assert "cta-ci-build.el9" in report
    if merge_request:
        assert "Over budget" in report
        assert ("| Image | Registry (compressed)" if baseline_error else "+10.0 MiB") in report
        assert report.strip() in api.post.call_args.kwargs["json"]["body"]
    else:
        client.assert_not_called()
        assert report.index("cta-ci-build.el9") < report.index("cta-ci-danger")
