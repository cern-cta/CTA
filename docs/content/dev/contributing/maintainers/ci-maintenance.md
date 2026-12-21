# CI Maintenance

Procedures for maintaining CI infrastructure. For pipeline usage, logs, and test development, see [Testing and CI](../../guides/testing/ci/index.md).

`DEFAULT` pipelines run `lint-rust-deny` on default-branch pushes and schedules to catch new Rust advisories between dependency changes.
Review its warnings separately because Renovate does not manage Rust dependencies.

## Weekly pipeline-image updates

Create two weekly schedules on the default branch, selecting the corresponding `pipeline-type` input:

1. `UPDATE_DEPENDENCIES`: Renovate proposes upstream dependency updates configured in `renovate.json`, including pinned versions in Dockerfiles and external CI image references.
2. `UPDATE_PIPELINE_IMAGES`: build the complete image set from the selected revision, then run Renovate to propose that release in `PIPELINE_IMAGE_VERSION`.

Schedule `UPDATE_DEPENDENCIES` first and leave time to review and merge its MRs before `UPDATE_PIPELINE_IMAGES` starts.
The schedules are independent: completing the dependency pipeline only creates or refreshes MRs, and does not make those changes available to the image build.
The image refresh includes dependency changes only when they have been merged into its selected revision; changes merged later are picked up by the next refresh, or by a manually started refresh after merging.

The two types separate review of upstream version changes from building and adopting CTA's CI images.
Dependency updates change the source definitions; the image refresh builds and publishes those definitions, then proposes adopting the completed image set through a separate MR.
This keeps ordinary pipelines on their pinned image release until that adoption MR is merged, and allows image rebuilds without changing upstream version pins.

Generated MRs carry `type::maintenance` and `ci: general` labels and are assigned to `GITLAB_USER_LOGIN`: the schedule owner for automatic scheduled runs, or the triggering user for manual runs and manual jobs.
Review and approve the generated MRs through the normal GitLab workflow.
Renovate enables GitLab automerge without approving MRs or bypassing approval rules.
The GitLab project must require human approval and successful pipelines before merging; these requirements are enforced by GitLab, not by `renovate.json`.
Both pipeline types can also be started manually. On feature branches, the image refresh's `update-pipeline-image-version` job is manual and targets that branch.

Renovate reads the dependency references selected by `renovate.json` and queries upstream container registries and GitHub/Git tags or releases for newer versions and updated digests. It applies the configured versioning rules and groups eligible upstream version and digest updates, including major upgrades, into one MR.
Upstream updates have a 14-day [release-age cooldown](https://docs.renovatebot.com/key-concepts/minimum-release-age/), matching Python and Cargo. `registry.cern.ch` and `gitlab-registry.cern.ch` are exempt. Updates without an upstream release timestamp are held. This currently affects Quay and GHCR, whose pins may need manual updating.

Renovate tracks the Python interpreter selected by `.python-version`.
To adopt another Python minor version, update the allowed-version range in `renovate.json` and validate compatibility.

Renovate uses `CI_API_TOKEN`, which needs GitLab API and repository write access for the bot account. It uses `GITHUB_API_TOKEN` for GitHub dependency lookups.

EOS and dCache service images in `project.json`, the catalogue-updater image in `ci/orchestration/helm/cta-tools/values.yaml`, and Helm chart dependency versions are maintained manually.
Select compatible releases and run the affected integration tests when updating them.

### Add or update an image dependency

Use this procedure when a CI job needs a new tool or a change to an existing image dependency. If the package itself must first be added or updated in `cta-dependencies`, follow [CTA Dependencies](dependencies.md). See [GitLab CI Conventions](../../guides/conventions/gitlab.md#execution-images-and-scripts) for deciding between image-build and runtime installation.

1. On a feature branch, update the Dockerfile for the image used by the affected job. Shared images live in `docker/pipeline/`; platform-specific build and test images use `docker/cta/<platform>/build.Dockerfile` and `test.Dockerfile`. Keep shared images platform-independent and put any dependency-specific explanation beside the installation command.
2. Push the branch and start a pipeline on it with `pipeline-type` set to `UPDATE_PIPELINE_IMAGES`. This builds and publishes a new, versioned image set from your changed Dockerfiles. Check that all image builds succeed.
3. Start the manual `update-pipeline-image-version` job. It opens a version-update MR targeting your feature branch. Review and merge that MR into the feature branch to adopt the new `PIPELINE_IMAGE_VERSION` there.
4. Run normal validation on the updated feature branch and check that the affected jobs succeed using the new images. Add any job changes that depend on the new tool after adopting the image version.
5. Submit the feature branch through the normal review and merge workflow. Include both the Dockerfile changes and the image-version update so the default branch adopts the tested images.

Changing a Dockerfile alone does not update the pinned images used by ordinary pipelines. If you revise the Dockerfile again, repeat the image build and version update before validating it.

## Scheduled pipelines

Agree with the team which pipelines should run on a schedule and how often. Create or edit those schedules in GitLab’s pipeline schedules; their target branch, timing, and inputs are visible there and do not need a separate inventory.

The maintainer responsible for CI should keep the schedules working, investigate failures, and take over ownership when needed. After changing a schedule, run it from the schedules page and check the result so that schedule-specific CI rules are exercised.

## Custom runner maintenance

Runner provisioning and host configuration are documented in [Tape Operations: CI](https://tapeoperations.docs.cern.ch/dev/ci/) (CERN-internal).

1. Open **Settings → CI/CD → Runners** in GitLab, find the runner, and pause it. Pausing stops new jobs; it does not stop jobs already running. See [GitLab’s runner controls](https://docs.gitlab.com/ci/runners/runners_scope/#pause-or-resume-a-project-runner).
2. Open the runner’s details and inspect its jobs. Wait until all active jobs have finished, including any still preparing or canceling. Do not start host maintenance while a job is active.
3. Apply the required updates using the internal setup procedure. From a CTA checkout, run the health check as the runner’s execution user with its normal Kubernetes context:

    ```bash
    bash ci/checks/check_runner_healthy.sh
    ```

4. Fix any failed checks, then resume the runner in GitLab. Open its job list and follow the next system-test job it picks up. If none is queued, retry `test-client` from a recent successful pipeline; for the stress runner, start `stress-test`.
5. Check the runner identity shown on the job page or at the start of its log, and confirm the job succeeds. A retry may be assigned to another eligible runner; in that case, follow a job actually assigned to the maintained runner. If it fails because of the maintenance, pause the runner again and resolve the problem.

## Credentials and service accounts

Do not schedule credential rotations on a Friday unless unavoidable; leave time during the working week to detect and resolve problems.

Rotate credentials at their provider, then update the corresponding **Settings → CI/CD → Variables** entry in GitLab, including inherited group variables where applicable. Preserve the variable’s protection, masking, and environment scope.

If the provider supports overlapping credentials, install the replacement before revoking the old one. If rotation invalidates the old credential immediately, coordinate a short interruption and update the CI/CD variable promptly; avoid starting affected jobs during the change.

For Kubernetes secrets, pause the affected runner and wait for its active jobs to finish as described above before rotating the credential and updating the secret. Update each affected cluster or namespace, then resume the runner. Check the next affected job for authentication or image-pull errors; retry jobs that failed during the rotation after the new credential is in place.
