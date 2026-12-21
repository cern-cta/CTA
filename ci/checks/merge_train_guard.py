# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check whether a merge train can skip jobs that already passed.

Write MERGE_TRAIN_DUPLICATE=true if a merged results pipeline passed
with the same changes and target commit. Otherwise, write false so the
full pipeline runs. This includes cases where the check is inconclusive.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any


def api_get(
    project_url: str, *path_segments: str, query: dict[str, str | int] | None = None
) -> tuple[Any, dict[str, str], str]:
    encoded_path = "/".join(urllib.parse.quote(segment, safe="") for segment in path_segments)
    url = f"{project_url}/{encoded_path}"
    if query:
        url = f"{url}?{urllib.parse.urlencode(query)}"
    credentials = [
        ("job_token", "JOB-TOKEN", os.environ.get("GITLAB_JOB_TOKEN", "")),
        ("project_token", "PRIVATE-TOKEN", os.environ.get("GITLAB_READ_API_TOKEN", "")),
    ]
    last_error: Exception | None = None
    for authentication, header, token in credentials:
        if not token:
            continue
        request = urllib.request.Request(  # noqa: S310
            url,
            headers={header: token},
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:  # noqa: S310
                headers = {key.lower(): value for key, value in response.headers.items()}
                return json.load(response), headers, authentication
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as error:
            last_error = error
    raise RuntimeError(f"GitLab API request failed: {last_error}")


def is_duplicate(  # noqa: PLR0911
    project_url: str, *, pipeline_id: str, commit_sha: str, mr_iid: str, target_branch: str
) -> tuple[bool, str]:
    # Resolve the target through the API rather than a local remote-tracking ref, which may be stale in a shallow clone.
    branch, _, authentication = api_get(project_url, "repository", "branches", target_branch)
    target_sha = str(branch["commit"]["id"])

    # GitLab can represent the synthetic result as either a single-parent commit or a two-parent merge commit.
    # This depends on the merge strategy (fast forward merges vs merge commits)
    # In both cases, a direct parent matching the current target HEAD proves this is the first entry
    # in an unchanged train.
    commit_info = subprocess.run(  # noqa: S603
        ["/usr/bin/git", "show", "--no-patch", "--format=%H%n%P%n%s", commit_sha],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.splitlines()
    if len(commit_info) < 3:
        return False, "malformed_synthetic_commit"

    synthetic_sha = commit_info[0]
    parents = commit_info[1].split()
    subject = " ".join(commit_info[2:])
    print(f"Synthetic commit: {synthetic_sha} ({subject})")
    print(f"Synthetic parents: {', '.join(parents) if parents else 'none'}")
    print(f"Current target: {target_branch} at {target_sha}")

    if len(parents) not in {1, 2}:
        print(f"Expected one or two synthetic commit parents, found {len(parents)}.")
        return False, "synthetic_commit_has_unexpected_parent_count"
    if target_sha not in parents:
        print("The current target HEAD is not a direct parent of the synthetic commit.")
        return False, "target_advanced_or_train_not_empty"

    print("The current target HEAD is a direct parent of the synthetic commit.")

    # MR pipeline history contains detached, merged-results, and merge-train pipelines.
    # Ref, source, status, and commit checks below distinguish the reusable merged-results pipelines.
    pipelines, headers, authentication = api_get(
        project_url, "merge_requests", mr_iid, "pipelines", query={"per_page": 100}
    )
    if not isinstance(pipelines, list):
        return False, "malformed_pipeline_response"
    pipeline_history_paginated = bool(headers.get("x-next-page", ""))

    # GitLab regenerates synthetic commits, so equivalent merged-results and train commits can have different SHAs.
    # Compare their target parent and resulting trees instead.
    print(f"Checking {len(pipelines)} merge request pipelines for a successful equivalent run.")
    merged_results_ref = f"refs/merge-requests/{mr_iid}/merge"
    # Only successful pipelines on GitLab's merged-results ref are eligible.
    # The current train pipeline is excluded explicitly even though it normally uses the /train ref.
    candidates = [
        pipeline
        for pipeline in pipelines
        if str(pipeline.get("id", "")) != pipeline_id
        and pipeline.get("status") == "success"
        and pipeline.get("source") == "merge_request_event"
        and pipeline.get("ref") == merged_results_ref
        and isinstance(pipeline.get("sha"), str)
    ]

    match = None
    for candidate in candidates:
        candidate_sha = candidate["sha"]
        # The candidate must have been built directly on the same target HEAD as the current train commit.
        # This rejects a successful merged-results pipeline created before the target branch advanced.
        candidate_commit, _, authentication = api_get(project_url, "repository", "commits", candidate_sha)
        candidate_parents = candidate_commit.get("parent_ids", [])
        print(
            f"Comparing merged-results pipeline {candidate.get('id')} at {candidate_sha}; "
            f"parents: {', '.join(candidate_parents) if candidate_parents else 'none'}"
        )
        if target_sha not in candidate_parents:
            print("Candidate was not based directly on the current target HEAD.")
            continue

        # A straight comparison checks the two resulting repository trees without following merge ancestry.
        # Zero diffs means the earlier pipeline tested exactly the content that the train would test again.
        comparison, _, authentication = api_get(
            project_url,
            "repository",
            "compare",
            query={"from": candidate_sha, "to": commit_sha, "straight": "true"},
        )
        diffs = comparison.get("diffs")
        if comparison.get("compare_timeout") or not isinstance(diffs, list):
            print("Candidate comparison was incomplete or malformed.")
            continue
        print(f"Candidate differs from the train commit in {len(diffs)} file(s).")
        if not diffs:
            match = candidate
            break

    if match is None:
        # A match in this page is conclusive, regardless of whether older pages exist.
        # Without a match, however, an unsearched page might contain the equivalent successful pipeline.
        if pipeline_history_paginated:
            print("No match was found on the first page, and older pipeline history was not searched.")
            return False, "pipeline_history_paginated"

        # Print the complete bounded response so unexpected GitLab ref or response behavior is visible in the job log.
        for pipeline in pipelines:
            print(
                "Pipeline candidate: "
                f"id={pipeline.get('id')} status={pipeline.get('status')} source={pipeline.get('source')} "
                f"sha={pipeline.get('sha')} ref={pipeline.get('ref')} name={pipeline.get('name')}"
            )
        return False, "no_matching_successful_pipeline"

    print(
        f"Equivalent successful pipeline found: {match.get('web_url', match.get('id'))} "
        f"(authentication: {authentication}, target: {target_sha})"
    )
    return True, "equivalent_successful_pipeline"


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="GitLab API requests use GITLAB_JOB_TOKEN, then GITLAB_READ_API_TOKEN if needed.",
    )
    parser.add_argument("--gitlab-url", metavar="URL", help="GitLab instance URL")
    parser.add_argument("--project-id", metavar="ID", help="GitLab project ID")
    parser.add_argument("--pipeline-id", metavar="ID", help="Current pipeline ID")
    parser.add_argument("--commit-sha", metavar="SHA", help="Merge train commit in the local checkout")
    parser.add_argument("--event-type", metavar="TYPE", help="Only merge_train events can skip jobs")
    parser.add_argument("--mr-iid", metavar="IID", help="Merge request number within the project")
    parser.add_argument("--target-branch", metavar="BRANCH", help="Merge request target branch")
    parser.add_argument(
        "--dotenv", metavar="FILE", default="merge-train.env", help="Output file (default: %(default)s)"
    )
    args = parser.parse_args()

    # Any missing or unexpected information fails safe by publishing a "run" decision to downstream jobs.
    try:
        if args.event_type != "merge_train":
            duplicate, reason = False, "not_merge_train"
        elif not all(
            (args.gitlab_url, args.project_id, args.pipeline_id, args.commit_sha, args.mr_iid, args.target_branch)
        ):
            duplicate, reason = False, "missing_context"
        else:
            project_id = urllib.parse.quote(args.project_id, safe="")
            duplicate, reason = is_duplicate(
                f"{args.gitlab_url.rstrip('/')}/api/v4/projects/{project_id}",
                pipeline_id=args.pipeline_id,
                commit_sha=args.commit_sha,
                mr_iid=args.mr_iid,
                target_branch=args.target_branch,
            )
    except (KeyError, RuntimeError, subprocess.SubprocessError, TypeError, ValueError) as error:
        print(f"Merge-train guard was inconclusive; running the job: {error}", file=sys.stderr)
        duplicate = False
        reason = f"inconclusive:{type(error).__name__}"
    print(f"Merge-train guard decision: {'skip' if duplicate else 'run'} ({reason})")
    with open(args.dotenv, "w") as output:
        output.write(f"MERGE_TRAIN_DUPLICATE={'true' if duplicate else 'false'}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
