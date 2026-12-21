# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Report one CI job result to the release issue."""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from gitlab_api import GitLabAPI
from release_config import ReleaseConfig
from release_context import ReleaseContext, ReleaseWorkflowError
from release_version import CTAVersion

RESULTS = {"success": "✅ Succeeded", "failed": "❌ Failed", "canceled": "⏹️ Canceled"}


def render_job(job: dict[str, Any], description: str) -> str:
    """Render a completed job; omitted, skipped, or unstarted jobs produce no report."""
    result = RESULTS.get(job["status"])
    if result is None:
        return ""
    return f"{result}: {description} — [{job['name']}]({job['web_url']})"


def publish_report(
    api: GitLabAPI,
    config: ReleaseConfig,
    tag: str,
    pipeline_id: str,
    pipeline_url: str,
    report: str,
    job_name: str,
) -> None:
    """Update one job result in the pipeline thread without replacing other results or replies."""
    release = CTAVersion.parse(tag)
    version = CTAVersion(*release.core).text
    issues = ReleaseContext(Path.cwd(), config, api, dry_run=False).find_release_issues(version)
    # Prereleases may precede the release issue and changelog.
    if not issues and (release.development or release.release_candidate):
        return
    if len(issues) != 1:
        raise ReleaseWorkflowError(
            f"Expected one release issue titled {config.issue_title(version)!r}, found {len(issues)}"
        )

    endpoint = f"issues/{issues[0]['iid']}/discussions"
    pipeline_marker = f"<!-- cta-release-pipeline:{pipeline_id} -->"
    job_marker = f"<!-- cta-release-job:{pipeline_id}:{job_name} -->"
    body = f"{report}\n\n{job_marker}"
    # The CI resource group prevents concurrent reporters from creating duplicate pipeline threads.
    discussion = next(
        (
            item
            for item in api.get_all(endpoint)
            if any(pipeline_marker in note.get("body", "") for note in item.get("notes", []))
        ),
        None,
    )
    if discussion is None:
        heading = f"### Release pipeline for `{tag}`\n\n[View pipeline]({pipeline_url})\n\n{pipeline_marker}"
        discussion = api.post(endpoint, json={"body": heading})
    notes_endpoint = f"{endpoint}/{discussion['id']}/notes"
    for note in discussion.get("notes", []):
        if job_marker in note.get("body", ""):
            api.put(f"{notes_endpoint}/{note['id']}", json={"body": body})
            return
    api.post(notes_endpoint, json={"body": body})


def main(argv: list[str] | None = None) -> int:
    """Read the source job's latest attempt and update its release discussion note."""
    parser = argparse.ArgumentParser(
        description="Post the result of a GitLab CI job to the CTA release issue.",
        epilog="GITLAB_API_TOKEN must have permission to comment on release issues.",
    )
    parser.add_argument("--gitlab-url", required=True, metavar="URL", help="GitLab instance URL")
    parser.add_argument("--project-id", required=True, metavar="ID", help="GitLab project ID")
    parser.add_argument("--pipeline-id", required=True, metavar="ID", help="Pipeline containing the job")
    parser.add_argument("--pipeline-url", required=True, metavar="URL", help="Link to the pipeline")
    parser.add_argument("--pipeline-name", metavar="NAME", help="Heading for the job result")
    parser.add_argument("--tag", required=True, help="CTA release tag, e.g. v6.1.0")
    parser.add_argument("--job", required=True, help="Exact job name, including matrix values")
    parser.add_argument("--description", required=True, metavar="TEXT", help="Job description shown in the comment")
    args = parser.parse_args(argv)
    token = os.environ.get("GITLAB_API_TOKEN")
    if not token:
        parser.error("GITLAB_API_TOKEN is required to publish release reports")

    try:
        config = ReleaseConfig(gitlab_url=args.gitlab_url, project_id=args.project_id)
        api = GitLabAPI(config.gitlab_url, config.project_id, token)
        jobs = api.get_all(f"pipelines/{args.pipeline_id}/jobs", params={"include_retried": "false"})
        job = next((item for item in jobs if item["name"] == args.job), None)
        if job is None:
            return 0
        report = render_job(job, args.description)
        if report:
            # Identify the platform/backend variant without depending on a producer's artifacts.
            if args.pipeline_name:
                report = f"**{args.pipeline_name}**\n\n{report}"
            publish_report(api, config, args.tag, args.pipeline_id, args.pipeline_url, report, args.job)
    except Exception as error:
        # CI marks this job allow_failure; keep errors visible without failing publication.
        print(f"ERROR: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
