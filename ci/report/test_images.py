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
    ("size", "status"), [(95, "✅ OK"), (105, "✅ OK"), (106, "⚠️ Size increase"), (111, "❌ Over limit (+1.0 MiB)")]
)
def test_report_status(size: int, status: str) -> None:
    data = {"variant": "el9", "images": {"taped": {"bytes": size * MIB, "local": "200 MB", "budget_mib": 110}}}
    previous = {"commit": "abc", "images": {"taped": {"bytes": 100 * MIB}}}
    section = pipeline.image_table(data, previous)
    table = section.body
    assert section.expanded == (size > 105)
    if size <= 105:
        assert section.details().startswith("<details>\n<summary>✅ CTA images · 1 passed</summary>")
    elif size == 106:
        assert section.details().startswith("<details open>\n<summary>⚠️ CTA images · 1 warning</summary>")
    assert "| Target branch | Local | Change | Registry (compressed) | Size limit |" in table
    assert f"| 100.0 MiB | 200 MB | {size - 100:+.1f} MiB" in table
    assert f"| {size:.1f} MiB | 110 MiB | {status} |" in table
    assert status in table
    without_baseline = pipeline.image_table(data, None).body
    assert without_baseline.startswith("| Image | Local | Registry (compressed) | Size limit | Status |")
    assert f"| `taped` | 200 MB | {size:.1f} MiB | 110 MiB |" in without_baseline
    assert "Size increase" not in without_baseline


def test_small_overrun_is_visible() -> None:
    data = {"images": {"taped": {"bytes": MIB + 1, "local": "2 MB", "budget_mib": 1}}}
    assert "❌ Over limit (<0.1 MiB)" in pipeline.image_table(data, None).body


def test_summary_counts_each_image_once() -> None:
    current = {
        "images": {
            name: {"bytes": 110 * MIB, "local": "300 MB", "budget_mib": limit}
            for name, limit in [("taped", 100), ("tools", 120), ("rmcd", 120)]
        }
    }
    previous = {"commit": "abc", "images": {name: {"bytes": 100 * MIB} for name in current["images"]}}
    section = pipeline.image_table(current, previous)
    assert section.icon == "❌"
    assert section.summary == "1 over limit, 2 warnings"


def test_update_only_own_comment_and_ignore_stale_pipeline(report_env: None) -> None:
    api = MagicMock()
    api.authenticate.return_value = {"id": 42}
    api.get_all.return_value = [{"author": {"id": 1}, "body": pipeline.MARKER}]
    sections = {"el9.objectstore": pipeline.Section("CTA images", "1 passed", "result")}
    pipeline.publish(api, "123", 8, 8, sections)
    note = api.post.call_args.kwargs["json"]
    api.get_all.return_value = [{"author": {"id": 42}, "id": 4, **note}]
    pipeline.publish(api, "123", 7, 10, sections)
    api.put.assert_not_called()
    sections["el9.objectstore"].body = "updated"
    pipeline.publish(api, "123", 9, 9, sections)
    assert api.put.call_args.args == ("merge_requests/123/notes/4",)
    assert "updated" in api.put.call_args.kwargs["json"]["body"]
    assert "result" not in api.put.call_args.kwargs["json"]["body"]
    api.post.assert_called_once()


def test_variant_order_is_independent_of_completion_order(report_env: None) -> None:
    parent = {"el9.objectstore": "main build", "ci": "shared images"}
    child = {"el10.pgall": "first build"}
    other = {"el10.pgsched": "other build"}
    first = pipeline.merge_comment("", 10, 11, child)
    assert "[pipeline #10](https://gitlab.example/cta/-/pipelines/10)" in first
    result = pipeline.merge_comment(first, 10, 10, parent)
    result = pipeline.merge_comment(result, 10, 12, other)
    reverse = pipeline.merge_comment("", 10, 12, other)
    reverse = pipeline.merge_comment(reverse, 10, 10, parent)
    assert pipeline.merge_comment(reverse, 10, 11, child) == result
    assert result.index("main build") < result.index("first build") < result.index("other build")
    assert result.index("other build") < result.index("shared images")
    assert pipeline.merge_comment(result, 10, 10, parent) == result


@pytest.mark.parametrize("retry_id", [11, 13])
def test_retry_replaces_only_its_variant(report_env: None, retry_id: int) -> None:
    parent = pipeline.merge_comment("", 10, 10, {"el9.objectstore": "main build", "ci": "shared images"})
    first = pipeline.merge_comment(parent, 10, 11, {"el10.pgall": "first build"})
    retry = pipeline.merge_comment(first, 10, retry_id, {"el10.pgall": "updated build"})
    assert "first build" not in retry
    assert retry.count("updated build") == 1
    assert "main build" in retry
    assert "shared images" in retry


def test_stale_child_cannot_replace_newer_variant(report_env: None) -> None:
    latest = pipeline.merge_comment("", 10, 13, {"el10.pgall": "retry"})
    assert pipeline.merge_comment(latest, 10, 11, {"el10.pgall": "old"}) == latest


def test_new_parent_resets_all_sections_even_when_child_finishes_first(report_env: None) -> None:
    old = pipeline.merge_comment("", 10, 10, {"el9.objectstore": "main build", "ci": "shared images"})
    fresh = pipeline.merge_comment(old, 14, 15, {"debian13.pgall": "new build"})
    assert "new build" in fresh
    assert "shared images" not in fresh
    assert "main build" not in fresh


@pytest.fixture
def report_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CI_PIPELINE_ID", "12")
    monkeypatch.setenv("IMAGE_PLATFORM", "el9")
    monkeypatch.setenv("SCHEDULER_TYPE", "objectstore")
    monkeypatch.setenv("ENABLE_ORACLE_SUPPORT", "true")
    monkeypatch.setenv("CI_PIPELINE_URL", "https://gitlab.example/12")
    monkeypatch.setenv("CI_PROJECT_URL", "https://gitlab.example/cta")
    monkeypatch.setenv("CI_COMMIT_SHA", "abcdef12" * 5)
    monkeypatch.setenv("CI_COMMIT_SHORT_SHA", "abcdef12")
    monkeypatch.setenv("CI_PROJECT_ID", "1")
    monkeypatch.setenv("CI_SERVER_URL", "https://gitlab.example")
    monkeypatch.setenv("CI_API_TOKEN", "test")
    monkeypatch.setenv("CI_MERGE_REQUEST_IID", "2")
    monkeypatch.setenv("CI_MERGE_REQUEST_TARGET_BRANCH_NAME", "main")


def test_child_updates_only_its_variant(report_env: None, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("CI_PIPELINE_SOURCE", "parent_pipeline")
    monkeypatch.setenv("CTA_REPORT_PARENT_ID", "10")
    monkeypatch.setenv("IMAGE_PLATFORM", "debian13")
    monkeypatch.setenv("SCHEDULER_TYPE", "pgsched")
    monkeypatch.setenv("ENABLE_ORACLE_SUPPORT", "false")
    image = {"bytes": 100 * MIB, "local": "300 MB", "budget_mib": 250}
    images.RESULT.write_text(json.dumps({"variant": "debian13", "images": {"cta-taped": image}}))
    parent = pipeline.merge_comment("", 10, 10, {"el9.objectstore": "EL9", "ci": "shared images"})
    with patch.object(pipeline, "GitLabAPI") as client:
        api = client.return_value
        api.authenticate.return_value = {"id": 42}
        api.get.return_value = {"variant": "el9"}
        api.get_all.return_value = [{"author": {"id": 42}, "id": 4, "body": parent}]
        pipeline.main()
    api.get_all.assert_called_once_with("merge_requests/2/notes")
    comment = api.put.call_args.kwargs["json"]["body"]
    assert '<a href="https://gitlab.example/12">CTA images (Debian13, pgall)</a>' in comment
    assert comment.index("EL9") < comment.index("Debian13") < comment.index("shared images")
    assert "[pipeline #10](https://gitlab.example/cta/-/pipelines/10)" in comment
    assert "[pipeline #12](https://gitlab.example/cta/-/pipelines/12)" in pipeline.REPORT.read_text()
    assert "Target branch" not in comment
    assert "EL9" not in pipeline.REPORT.read_text()


@pytest.mark.parametrize(("merge_request", "baseline_error"), [(True, False), (True, True), (False, False)])
def test_report_includes_ci_images(
    report_env: None, monkeypatch: pytest.MonkeyPatch, merge_request: bool, baseline_error: bool
) -> None:
    monkeypatch.setenv("CI_PIPELINE_SOURCE", "merge_request_event" if merge_request else "schedule")
    check = {"name": "cta-ci-build.el9", "local": "3.12 GB"}
    if merge_request:
        images.RESULT.write_text(
            json.dumps(
                {"variant": "el9", "images": {"cta-taped": {"bytes": 110 * MIB, "local": "300 MB", "budget_mib": 100}}}
            )
        )
    else:
        monkeypatch.delenv("CI_MERGE_REQUEST_IID")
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
    footer = (
        "---\n\nGenerated by [pipeline #12](https://gitlab.example/cta/-/pipelines/12) "
        f"for commit [`abcdef12`](https://gitlab.example/cta/-/commit/{'abcdef12' * 5})."
    )
    assert report.endswith(footer + "\n")
    assert "cta-ci-build.el9" in report
    assert "<details" not in report
    assert "### CI images" in report
    if merge_request:
        assert "Over limit" in report
        assert ("| Image | Local | Registry (compressed)" if baseline_error else "+10.0 MiB") in report
        comment = api.post.call_args.kwargs["json"]["body"]
        assert "#### 📊 CTA pipeline report" in comment
        assert (
            '<summary>❌ <a href="https://gitlab.example/12">CTA images (EL9, objectstore)</a>'
            " · 1 over limit</summary>" in comment
        )
        assert "<details>\n<summary>CI images · 1 built</summary>\n\n| Image | Local |" in comment
        assert comment.count("\n\n</details>") == 2
        assert "cta-ci-build.el9" in comment
        assert "cta-taped" in comment
        assert comment.endswith(footer)
    else:
        client.assert_not_called()
        assert report.index("cta-ci-build.el9") < report.index("cta-ci-danger")
