# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import json
import re
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

from ci.checks.check_gitlab_ci_before_script_guard import GitLabLoader, Reference
from ci.release.src.gitlab_api import GitLabAPIError
from ci.report import images, pipeline
from ci.report.images import MIB

BUILD = {"platform": "el9", "backend": "objectstore"}


def test_gate_covers_production_matrix_and_publication() -> None:
    ci = Path(".gitlab/ci")
    matrices = yaml.safe_load((ci / "templates/matrices.gitlab-ci.yml").read_text())[".matrices"]
    _, build = yaml.load_all((ci / "build-image.gitlab-ci.yml").read_text(), Loader=GitLabLoader)
    assert build["build-cta-images"]["parallel"] == Reference(".matrices", "all-cta-images")
    needs = {item["job"]: item for item in build["check-image-sizes"]["needs"]}
    assert needs["build-cta-images"]["parallel"] == Reference(".matrices", "production-cta-images")

    def targets(template: str) -> set[str]:
        return {name for row in matrices[template]["matrix"] for name in row["TARGET_NAME"]}

    assert (
        targets("all-cta-images") - {"cta-debug"}
        == targets("production-cta-images")
        == set(json.loads(images.BUDGETS.read_text()))
    )
    _, jobs = yaml.load_all((ci / "release.gitlab-ci.yml").read_text(), Loader=GitLabLoader)
    for name in ("publish-images-private", "publish-images-public"):
        needs = {item["job"]: item for item in jobs[name]["needs"]}
        assert needs["check-image-sizes"]["optional"] is True


@pytest.fixture
def taped_metrics(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DOCKER_PIPELINE_REGISTRY_PREFIX", "cta/test")
    monkeypatch.setenv("CI_COMMIT_SHORT_SHA", "abc")
    monkeypatch.setenv("PLATFORM", "el9")
    monkeypatch.setenv("SCHEDULER_TYPE", "objectstore")
    monkeypatch.setenv("CATALOGUE_TYPE", "oracle")
    monkeypatch.setattr(images, "BUDGETS", Path("test.json"))
    images.BUDGETS.write_text('{"cta-taped": 2}')
    images.METRICS.mkdir()
    (images.METRICS / "cta-taped.digest").write_text("sha256:" + "a" * 64)
    (images.METRICS / "cta-taped.size").write_text("10 MB\n")


@pytest.mark.parametrize(("extra", "exit_code"), [(0, 0), (1, 1)])
def test_budget_boundary_preserves_report(taped_metrics: None, extra: int, exit_code: int) -> None:
    with patch.object(images, "manifest", return_value={"layers": [{"size": MIB}, {"size": MIB + extra}]}):
        assert images.main() == exit_code
    result = json.loads(images.RESULT.read_text())
    assert result["build"] == BUILD
    assert result["images"]["cta-taped"] == {"bytes": 2 * MIB + extra, "local": "10 MB", "budget_mib": 2}


def test_missing_budget_preserves_other_measurements(taped_metrics: None, capsys: pytest.CaptureFixture[str]) -> None:
    (images.METRICS / "cta-new.digest").write_text("sha256:" + "b" * 64)
    with patch.object(images, "manifest", return_value={"layers": [{"size": MIB}]}):
        assert images.main() == 1
    assert f"Missing budget for cta-new in {images.BUDGETS}" in capsys.readouterr().out
    assert set(json.loads(images.RESULT.read_text())["images"]) == {"cta-taped"}


def test_missing_measurement_fails(taped_metrics: None) -> None:
    (images.METRICS / "cta-taped.digest").unlink()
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


@pytest.mark.parametrize(("field", "value"), [("platform", "el10"), ("backend", "pgall")])
def test_baseline_requires_matching_build(field: str, value: str) -> None:
    api = MagicMock()
    api.get.return_value = {"build": {**BUILD, field: value}}
    assert pipeline.baseline(api, "release/6", BUILD) is None
    api.get.assert_called_once_with("jobs/artifacts/release%2F6/raw/images.json", {"job": "check-image-sizes"})
    api.get.side_effect = GitLabAPIError("missing", 404)
    assert pipeline.baseline(api, "main", BUILD) is None


def test_report_collects_changed_pipeline_images() -> None:
    build = Path(".gitlab/ci/build-image.gitlab-ci.yml")
    _, jobs = yaml.load_all(build.read_text(), Loader=GitLabLoader)
    _, templates = yaml.load_all((build.parent / "templates/rules.gitlab-ci.yml").read_text(), Loader=GitLabLoader)
    automatic = [
        templates[rule.job][rule.key] if isinstance(rule, Reference) else rule
        for rule in jobs["build-pipeline-images-local"]["rules"]
    ]
    assert all(rule.get("when") == "never" or "changes" in rule for rule in automatic)
    assert all(rule.get("when") != "manual" for rule in automatic)
    report = Path(".gitlab/ci/report.gitlab-ci.yml")
    (report_jobs,) = yaml.load_all(report.read_text(), Loader=GitLabLoader)
    needs = report_jobs["report-pipeline"]["needs"]
    assert {"job": "build-pipeline-images-local", "optional": True, "artifacts": True} in needs


@pytest.mark.parametrize(
    ("baseline_mib", "delta_bytes", "status"),
    [
        (100, -5 * MIB, "OK"),
        (50, 5 * MIB, "OK"),  # 10% increase, exactly 5 MiB
        (200, 10 * MIB, "OK"),  # 10 MiB increase, exactly 5%
        (100, 6 * MIB, "Size increase"),
        (240, 10 * MIB + 1, "<0.1 MiB"),
        (200, 51 * MIB, "Over limit"),
    ],
)
def test_report_status(baseline_mib: int, delta_bytes: int, status: str) -> None:
    old = baseline_mib * MIB
    image = {"bytes": old + delta_bytes, "local": "300 MB", "budget_mib": 250}
    data = {"images": {"taped": image}}
    previous = {"branch": "main", "commit": "abc", "images": {"taped": {"bytes": old}}}
    section = pipeline.image_table(data, previous)
    assert status in section.body
    assert section.expanded == (status != "OK")
    assert f"{delta_bytes / MIB:+.1f} MiB" in section.body
    assert f"{delta_bytes / old:+.1%}" in section.body


def test_summary_counts_each_image_once() -> None:
    current = {
        "images": {
            name: {"bytes": 110 * MIB, "local": "300 MB", "budget_mib": limit}
            for name, limit in [("taped", 100), ("tools", 120), ("rmcd", 120)]
        }
    }
    previous = {"branch": "main", "commit": "abc", "images": {name: {"bytes": 100 * MIB} for name in current["images"]}}
    section = pipeline.image_table(current, previous)
    assert re.findall(r"\d+", section.summary) == ["1", "2"]
    assert section.body.count("Over limit") == 1
    assert section.body.count("Size increase") == 2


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
    monkeypatch.setenv("CI_PIPELINE_URL", "https://gitlab.example/cta/-/pipelines/12")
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
    build = {"platform": "debian13", "backend": "pgall"}
    image = {"bytes": 100 * MIB, "local": "300 MB", "budget_mib": 250}
    images.RESULT.write_text(json.dumps({"build": build, "images": {"cta-taped": image}}))
    parent = pipeline.merge_comment("", 10, 10, {"el9.objectstore": "EL9", "ci": "shared images"})
    with patch.object(pipeline, "GitLabAPI") as client:
        api = client.return_value
        api.authenticate.return_value = {"id": 42}
        api.get.return_value = {"variant": "el9"}
        api.get_all.return_value = [{"author": {"id": 42}, "id": 4, "body": parent}]
        pipeline.main()
    api.get_all.assert_called_once_with("merge_requests/2/notes")
    comment = api.put.call_args.kwargs["json"]["body"]
    assert '<a href="https://gitlab.example/cta/-/pipelines/12">Child pipeline #12</a>' in comment
    assert comment.index("EL9") < comment.index("Debian13") < comment.index("shared images")
    assert "[pipeline #10](https://gitlab.example/cta/-/pipelines/10)" in comment
    assert "[pipeline #12](https://gitlab.example/cta/-/pipelines/12)" in pipeline.REPORT.read_text()
    assert "| Image | Uncompressed | Compressed | Size limit | Status |" in comment
    assert "EL9" not in pipeline.REPORT.read_text()


@pytest.mark.parametrize(("branch", "baseline_error"), [("main", False), ("release/6", False), ("main", True)])
def test_mr_report_preserves_ci_images(
    report_env: None, monkeypatch: pytest.MonkeyPatch, branch: str, baseline_error: bool
) -> None:
    monkeypatch.setenv("CI_PIPELINE_SOURCE", "merge_request_event")
    monkeypatch.setenv("CI_MERGE_REQUEST_TARGET_BRANCH_NAME", branch)
    image = {"bytes": 110 * MIB, "local": "300 MB", "budget_mib": 100}
    images.RESULT.write_text(json.dumps({"build": BUILD, "images": {"cta-taped": image}}))
    previous = {"build": BUILD, "commit": "abc", "images": {"cta-taped": {"bytes": 80 * MIB}}}
    directory = Path("pipeline-images")
    directory.mkdir()
    (directory / "42.json").write_text(json.dumps({"name": "cta-ci-build.el9", "local": "3.12 GB"}))
    with patch.object(pipeline, "GitLabAPI") as client:
        api = client.return_value
        api.get.side_effect = [GitLabAPIError("unavailable", 503) if baseline_error else previous]
        api.get_all.return_value = []
        pipeline.main()
    encoded = branch.replace("/", "%2F")
    api.get.assert_called_once_with(f"jobs/artifacts/{encoded}/raw/images.json", {"job": "check-image-sizes"})
    api.get_all.assert_called_once_with("merge_requests/2/notes")
    report = pipeline.REPORT.read_text()
    comment = api.post.call_args.kwargs["json"]["body"]
    for output in (report, comment):
        assert "| Image | Uncompressed |" in output
        assert "cta-ci-build.el9" in output
        assert "cta-taped" in output
        assert "Over limit" in output
        if baseline_error:
            assert "| Image | Uncompressed | Compressed | Size limit | Status |" in output
            assert "| `cta-taped` | 300 MB | 110.0 MiB | 100 MiB |" in output
        else:
            assert (
                "| Image | MR (uncompressed) | MR (compressed) | "
                f"`{branch}` (compressed) | Change | Size limit | Status |" in output
            )
            assert "| `cta-taped` | 300 MB | 110.0 MiB | 80.0 MiB | +30.0 MiB (+37.5%) | 100 MiB |" in output
    assert comment.count("https://gitlab.example/cta/-/pipelines/12") == 1
    assert "<details" not in report
    assert "<details open>" in comment
    assert "<details>" in comment


@pytest.mark.parametrize("source", ["schedule", "merge_request_event"])
def test_report_sorts_local_images_without_posting(
    report_env: None, monkeypatch: pytest.MonkeyPatch, source: str
) -> None:
    monkeypatch.setenv("CI_PIPELINE_SOURCE", source)
    if source == "schedule":
        monkeypatch.delenv("CI_MERGE_REQUEST_IID")
    else:
        monkeypatch.delenv("CI_API_TOKEN")
    directory = Path("pipeline-images")
    directory.mkdir()
    (directory / "41.json").write_text(json.dumps({"name": "cta-ci-danger", "local": "105 MB"}))
    (directory / "42.json").write_text(json.dumps({"name": "cta-ci-build.el9", "local": "3.12 GB"}))
    with patch.object(pipeline, "GitLabAPI") as client:
        pipeline.main()
    client.assert_not_called()
    report = pipeline.REPORT.read_text()
    assert report.index("cta-ci-build.el9") < report.index("cta-ci-danger")
