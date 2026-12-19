# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Render a pipeline summary and maintain one comment per merge request."""

import json
import os
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote

from ci.release.src.gitlab_api import GitLabAPI, GitLabAPIError
from ci.report.images import MIB, RESULT

MARKER = "<!-- cta-pipeline-report -->"
REPORT = Path("pipeline-report.md")


def baseline(api: GitLabAPI, branch: str, variant: str) -> dict[str, Any] | None:
    try:
        data = api.get(f"jobs/artifacts/{quote(branch, safe='')}/raw/{RESULT}", {"job": "check-image-sizes"})
    except GitLabAPIError as error:
        if error.status_code != 404:
            print(f"Could not load image baseline for {branch}: {error}")
        return None
    return data if data["variant"] == variant else None


def image_table(current: dict[str, Any], previous: dict[str, Any] | None) -> str:
    lines = ["### CTA images", ""]
    if previous:
        lines.append(f"Compared with target branch commit `{previous['commit']}`.")
        lines.extend(
            [
                "",
                "| Image | Target branch | Registry (compressed) | Change | Local | Budget | Status |",
                "|---|---:|---:|---:|---:|---:|---|",
            ]
        )
    else:
        lines.extend(["| Image | Registry (compressed) | Local | Budget | Status |", "|---|---:|---:|---:|---|"])
    for name, image in current["images"].items():
        size = image["bytes"]
        limit = image["budget_mib"]
        status = "✅ OK"
        target = change = "—"
        if previous and name in previous["images"]:
            old = previous["images"][name]["bytes"]
            delta = size - old
            target = f"{old / MIB:.1f} MiB"
            change = f"{delta / MIB:+.1f} MiB ({delta / old:+.1%})"
            if delta > 5 * MIB and delta > old * 0.05:
                status = "⚠️ Growth"
        excess = size - limit * MIB
        if excess > 0:
            amount = f"+{excess / MIB:.1f}" if excess >= 0.1 * MIB else "<0.1"
            status = f"❌ Over budget ({amount} MiB)"
        registry = f"{size / MIB:.1f} MiB"
        measurements = f"{target} | {registry} | {change}" if previous else registry
        lines.append(f"| `{name}` | {measurements} | {image['local']} | {limit} MiB | {status} |")
    return "\n".join(lines)


def pipeline_images(api: GitLabAPI, pipeline_id: int) -> list[dict[str, str]]:
    # Most of this matrix is manual. Collect finished checks without depending on skipped jobs.
    try:
        jobs = api.get_all(f"pipelines/{pipeline_id}/jobs", {"scope[]": "success"})
    except GitLabAPIError as error:
        print(f"Could not list jobs for pipeline {pipeline_id}: {error}")
        return []

    checks = []
    for job in jobs:
        if not job["name"].startswith("build-pipeline-images-local:"):
            continue
        job_id = job["id"]
        try:
            checks.append(api.get(f"jobs/{job_id}/artifacts/pipeline-images/{job_id}.json"))
        except GitLabAPIError as error:
            print(f"Could not load image measurements for job {job_id}: {error}")
    return checks


def publish(api: GitLabAPI, iid: str, pipeline_id: int, report: str) -> None:
    endpoint = f"merge_requests/{iid}/notes"
    author = api.authenticate()["id"]
    body = {"body": f"{MARKER}\n<!-- pipeline {pipeline_id} -->\n{report}"}
    for note in api.get_all(endpoint):
        if note["author"]["id"] != author or not note["body"].startswith(MARKER):
            continue
        match = re.search(r"<!-- pipeline (\d+) -->", note["body"])
        if not match or int(match[1]) <= pipeline_id:
            api.put(f"{endpoint}/{note['id']}", json=body)
        return
    api.post(endpoint, json=body)


def main() -> None:
    pipeline_id = int(os.environ["CI_PIPELINE_ID"])
    sections = ["## 📊 CTA pipeline report"]
    iid = os.environ.get("CI_MERGE_REQUEST_IID")
    token = os.environ.get("CI_API_TOKEN")
    api = GitLabAPI(os.environ["CI_SERVER_URL"], os.environ["CI_PROJECT_ID"], token) if iid and token else None
    previous = None
    checks = []
    current = json.loads(RESULT.read_text()) if RESULT.exists() else None
    if api:
        if current:
            previous = baseline(api, os.environ["CI_MERGE_REQUEST_TARGET_BRANCH_NAME"], current["variant"])
        checks = pipeline_images(api, pipeline_id)
    elif iid:
        print("CI_API_TOKEN unavailable. Saving the report without posting an MR comment.")
    else:
        checks = [json.loads(path.read_text()) for path in Path("pipeline-images").glob("*.json")]
    if current:
        sections.append(image_table(current, previous))
    if checks:
        checks.sort(key=lambda item: item["name"])
        sections.append(
            "### CI images\n\n| Image | Local |\n|---|---:|\n"
            + "\n".join(f"| `{item['name']}` | {item['local']} |" for item in checks)
        )
    if not current and not checks:
        print("No image measurements available.")
        return
    commit_url = f"{os.environ['CI_PROJECT_URL']}/-/commit/{os.environ['CI_COMMIT_SHA']}"
    sections.append(
        "---\n\n"
        f"Generated by [`report-pipeline`]({os.environ['CI_JOB_URL']}) "
        f"in [pipeline #{pipeline_id}]({os.environ['CI_PIPELINE_URL']}) "
        f"for commit [`{os.environ['CI_COMMIT_SHORT_SHA']}`]({commit_url})."
    )
    report = "\n\n".join(sections)
    REPORT.write_text(report + "\n")
    print(report)
    if api and iid:
        publish(api, iid, pipeline_id, report)


if __name__ == "__main__":
    main()
