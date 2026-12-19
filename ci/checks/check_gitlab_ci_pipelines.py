# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check job selection and publication gates with GitLab CI Lint dry runs."""

import json
import os

from ci.release.src.gitlab_api import GitLabAPI


def check_pipeline(
    api: GitLabAPI, ref: str, expected: dict[str, str | None], inputs: dict[str, str] | None = None
) -> bool:
    # Pin nested local includes to the candidate commit. The simulated ref only supplies the branch or tag context.
    include = {
        "project": os.environ["CI_PROJECT_PATH"],
        "ref": os.environ["CI_COMMIT_SHA"],
        "file": "/.gitlab-ci.yml",
        "inputs": inputs or {},
    }
    print(f"Simulating {ref} with inputs {inputs or {}}", flush=True)
    result = api.post(
        "ci/lint",
        json={"content": json.dumps({"include": [include]}), "ref": ref, "dry_run": True, "include_jobs": True},
    )
    if not result["valid"]:
        print(*result["errors"], sep="\n")
        return False

    jobs = {job["name"]: job["when"] for job in result["jobs"]}
    valid = True
    for name, when in expected.items():
        if jobs.get(name) != when:
            print(f"{name}: expected {when or 'absent'}, got {jobs.get(name, 'absent')}")
            valid = False
    return valid


def main() -> int:
    api = GitLabAPI(os.environ["CI_SERVER_URL"], os.environ["CI_PROJECT_ID"], os.environ["CI_API_TOKEN"])
    branch = os.environ["CI_DEFAULT_BRANCH"]
    # Use existing tags so GitLab supplies real CI_COMMIT_TAG values. Check every scenario even after a mismatch.
    results = [
        check_pipeline(
            api,
            branch,
            {
                "build-cta": "on_success",
                "unit-test-oracle": "on_success",
                "test-client": "on_success",
                "stress-test": "manual",
                "internal-release-cta": None,
                "public-release-cta-stable": None,
            },
        ),
        check_pipeline(
            api,
            branch,
            {
                "build-cta": "on_success",
                "build-cta-pgsched": None,
                "unit-test-postgresql": "on_success",
                "unit-test-oracle": None,
            },
            inputs={"scheduler-type": "pgsched", "catalogue-type": "postgres"},
        ),
        check_pipeline(
            api,
            "v6.0.0.dev2",
            {
                "public-release-cta-testing": "on_success",
                "public-release-cta-stable": None,
                "publish-python-public": None,
            },
        ),
        check_pipeline(
            api,
            "v5.11.23.0-1",
            {
                "internal-release-cta": "on_success",
                "public-release-cta-stable": "manual",
                "stress-test": "on_success",
            },
        ),
    ]
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
