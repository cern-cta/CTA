# CI Pipelines

Use this guide to choose a pipeline, interpret its results, and investigate failures. For the wider validation process, see [CI Overview](index.md). Pipeline inputs are defined in `.gitlab-ci.yml`; individual jobs and their implementation details live under `.gitlab/ci/`.

## Pipeline design

Each pipeline has a defined purpose and a selected configuration: platform, scheduler, catalogue and other inputs. Additional configurations can run as separate child pipelines using the same CI definition with different inputs. This keeps each variant's results and build artifacts identifiable and lets developers request additional coverage when needed.

Pipeline types select the workflow, such as normal validation, dependency regression testing, or pipeline-image updates. They are distinct from build variants: a PostgreSQL scheduler child pipeline can still use the `DEFAULT` type.

Jobs use explicit `needs` dependencies so independent work can run in parallel once its prerequisites are ready. Shared runners and resources still limit concurrency, particularly for system and stress tests. Longer or specialized checks may be manual or scheduled to keep routine feedback timely.

CI jobs use pinned execution images so package updates do not silently change the environment of an existing pipeline definition.
In `DEFAULT` merge request pipelines, `build-pipeline-images-local` builds each image whose Dockerfile or build inputs changed.
The MR report waits for these builds and reads their sizes from job artifacts.
Only `UPDATE_PIPELINE_IMAGES` runs `build-pipeline-images` to build and push the complete set.
Updating the pinned images is a separate [maintenance workflow](../../../contributing/maintainers/ci-maintenance.md#weekly-pipeline-image-updates).

The MR report groups production image sizes by platform and build variant.
Manual variant pipelines update the same comment as their parent pipeline.
Each table compares download sizes with the target branch when the build configurations match.
Exceeding a budget in `ci/report/budgets.json` blocks image publication even when no comparison is available.
If an increase is intentional, explain it and update the budget in the same MR.

## Choose and run a pipeline

Merge requests and pushes to the default branch normally trigger validation automatically. To run a pipeline explicitly, open the [CTA pipelines page](https://gitlab.cern.ch/cta/CTA/-/pipelines), choose **New pipeline**, select the branch or tag, and set the inputs for the intended test.

Ordinary feature-branch pushes do not create push pipelines. Use the branch’s MR pipeline or start a pipeline manually if you need validation before opening an MR.

| `pipeline-type` | Use |
| --- | --- |
| `DEFAULT` | Validate the selected revision with the configured builds and tests. |
| `REGR_AGAINST_CTA_BRANCH` | Test a dependency combination, either building CTA from the selected revision or using an existing CTA image. |
| `REGR_AGAINST_CTA_VERSION` | Compatibility alias for `REGR_AGAINST_CTA_BRANCH`; use the latter for new runs. |
| `UPDATE_DEPENDENCIES` | Run Renovate on the default branch to propose upstream dependency updates. |
| `UPDATE_PIPELINE_IMAGES` | Rebuild the images used to execute CI jobs and propose updated image tags. See [CI Maintenance](../../../contributing/maintainers/ci-maintenance.md#weekly-pipeline-image-updates). |

For a regression pipeline, the main inputs are:

- `custom-cta-image-tag`: use an existing CTA image instead of building the selected Git revision. Leave empty to build that revision.
- `custom-eos-image-tag`: select the EOS image to test.

Use `scheduler-type` and `catalogue-type` to select the backends for system tests.
Choosing `oracle` adds Oracle catalogue support and Oracle unit tests while keeping PostgreSQL support and unit tests.
Debian 13 requires `scheduler-type: pgsched` and `catalogue-type: postgres` and selects both automatically.
Regression pipelines require Kubernetes system tests, which currently run only on EL9 and EL10.
Automatic EOS selection uses an EL9 image independently of the CTA platform; an explicit EOS image tag is used unchanged.

Use the input descriptions in the pipeline form for supported formats and defaults. Select compatible scheduler and catalogue settings for the chosen images. The selected Git revision still determines the pipeline configuration and test code.

[Scheduled pipelines](https://gitlab.cern.ch/cta/CTA/-/pipeline_schedules) provide additional periodic coverage; investigate their failures even when the MR pipeline passed. Schedule administration and pinned CI-image updates are covered in [CI Maintenance](../../../contributing/maintainers/ci-maintenance.md).

Scheduled system tests enable local telemetry; stress tests use their separate configuration.

### Choose tape drives

Enable the `use-virtual-drives` pipeline input to use [filesystem-backed virtual drives](../system-tests.md#virtual-drives-for-stress-tests) in system tests and child pipelines.
By default, regular system tests use SCSI drives, either emulated by mhvtl or provided by physical tape hardware.
Both stress jobs default to virtual drives regardless of the pipeline setting.

To change the selection for one job, set `use_virtual_drives` when you start or retry it.

GitLab omits `test-external-tape-formats` when you enable `use-virtual-drives`.
Tests that require `rmcd` are skipped when the job uses virtual drives.

## Read pipeline results

Use the live graph on the GitLab pipeline page to inspect the jobs and dependencies for that run. Job availability depends on the pipeline source, inputs, and changed files. Stages group jobs; explicit `needs` dependencies also control when jobs can start.

### Job status

- **Failed:** inspect the job log and reports to identify the failed check.
- **Manual:** the job needs an explicit start. Whether it blocks the pipeline depends on its configuration.
- **Skipped:** the job did not execute; this is not evidence that its checks passed.
- **Allowed to fail:** inspect the result even if the overall pipeline succeeds, particularly for release validation.

### Merge-train validation

In merge-train pipelines, the guard can avoid repeating validation when it finds an equivalent successful pipeline. Guarded jobs may finish successfully without rerunning their checks. Open `check-merge-train-duplicate` to see the decision and the earlier pipeline used as evidence. If the guard cannot establish equivalence, validation runs normally.

### Child pipelines and external checks

Follow downstream pipeline links when additional configurations are tested there. For asynchronous external checks, a successful trigger only confirms that the check was started; inspect its own result. Confirm that the pipeline and reports correspond to the revision under review.

## Useful jobs

| Job | When it matters |
| --- | --- |
| `danger-review` | Read the MR feedback and address contribution-metadata and documentation findings. See [Contributing through CERN GitLab](../../../contributing/gitlab.md). |
| `test-catalogue-schema-update` | Review migration results when changing catalogue schemas or migrations. See [Testing Migrations](../../../internals/shared-state/catalogue/testing.md). |
| `stress-test` | Assess sustained workload behaviour and performance using [Stress Tests](../stress-tests.md). |
| `reset-sccache` | If you suspect a compilation-cache problem, this manual job clears the MR branch's cache; retry the affected build afterwards. |

For publication jobs and release validation, follow [Release Procedure](../../../contributing/maintainers/releases.md). When modifying jobs, keep their rationale beside the YAML and follow [GitLab CI Conventions](../../conventions/gitlab.md).

## Investigating CI failures

Open the failed job and read its log to identify the failing command or test.

### Reports, logs, and artifacts

When jobs publish test or code-quality reports, use GitLab’s pipeline and MR report views to find individual failures and diagnostics, then open the relevant job log for context.

When the job publishes artifacts, browse or download them from its GitLab job page. Depending on the job, these may contain test reports, build outputs, or diagnostic logs such as `test_logs/`. Availability depends on what the job collected and whether the artifacts have expired. See [GitLab job artifacts](https://docs.gitlab.com/ci/jobs/job_artifacts/) for the download options.

Artifacts belong to the job and pipeline that produced them. For a child pipeline, open the child job to obtain its outputs; check the revision and variant before using downloaded packages or reports. Download evidence you need before its retention period expires.

### Download artifacts locally

The repository provides a helper that downloads and extracts one job’s artifacts. From the repository root:

```sh
./ci/ci-download-artifacts.sh <job-id-or-job-url>
```

The helper requires GitLab API authentication and prompts for a token when needed. By default, it extracts artifacts under `tmp/ci-job-artifacts/<job-id>/`; use `--help` for options.

### Investigate core dumps with ci-debug

From the repository root, use `ci-debug` to open an interactive debug container for a CI pipeline:

```sh
./ci/ci-debug.sh <pipeline-id-or-url>
```

The script downloads artifacts from failed system-test jobs and mounts them under `/artifacts` in the pipeline's debug image. It starts the pipeline's manual debug-image build if needed. Add `--job <job-name>` to select a specific system-test job; for a child pipeline, supply that child's pipeline ID or URL.

It requires Podman, `curl`, `jq`, and `unzip`, and prompts for GitLab API authentication (a token with the `api` scope) and container-registry login when needed. The pipeline must provide the debug-image job and retain the relevant artifacts.

### Reproduce or retry a failure

Use the collected evidence to reproduce the failure with the relevant [local test suite](../system-tests.md) or [debugging workflow](../../tools-and-environment/debugging.md). If the failure appears unrelated to your change, discuss it with the team.

Retry a job once you have resolved a transient failure.
Start a new pipeline to change the revision or pipeline inputs.

To change job inputs, select **Retry job with modified values** or open a manual job before starting it.
For example, use `verbose_pytest` to run system tests with `-vv`, or `collect_pod_logs` to keep pod logs even if the MR job succeeds.
