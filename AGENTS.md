# AGENTS.md — CTA (CERN Tape Archive)

Operating instructions for AI coding agents working in this repository.
CTA is CERN’s tape archive system, primarily written in C++ with Python and Rust components.
Read the relevant component documentation and conventions before editing.
Ask when unresolved ambiguity materially affects scope or correctness.

## Finding the relevant code

Use [Development](docs/content/dev/index.md) for workflows and architecture.
Build defaults, the C++ language version and platform configuration live in `project.json`; compiler options live in the root `CMakeLists.txt`.
The default Python interpreter is selected by `.python-version`; Python dependencies and compatibility settings live in `pyproject.toml`.

The intended layout places reusable libraries under `lib/<language>/`, command-line tools under `tools/`, and service applications under `app/`.
This layout is still being adopted: substantial code remains in top-level directories such as `scheduler/` and `taped/`.
Consult [Project Structure](docs/content/dev/getting-started/project-structure.md) and inspect the checkout for current locations; do not infer that code has moved to its intended destination.

Scope searches to relevant source directories and read targeted symbols or line ranges rather than entire large files.
Exclude `build/`, `build_rpm/`, `build_srpm/`, `target/` and other generated trees from normal source searches; they can contain extracted source copies.
Inspect specific build logs, generated files and staged installation output when needed for diagnosis or verification.

## Build and validation

Use `ci/cta-dev.sh build` by default so the agent and developer reuse the same build.
Respect the developer's defaults in `ci/.cta-dev.env`. The saved state in `build/.cta-dev-state/<platform>.json` records previous build options but does not restore them automatically.
Before reusing an existing build, compare the effective scheduler, Oracle support and generator with the saved configuration.
If any of these settings differ or the saved state is missing or invalid, investigate before building. In these cases, `cta-dev.sh` automatically cleans the platform build directory.

The default build compiles the C++ test runners and checks the example configurations.
Include `--enable-unit-tests` to run `cta-unit-tests-short` (C++ and Rust unit tests). Cargo may compile additional test artifacts.
Never configure or rebuild `build/<platform>/` by hand.
The build compiles an extracted source copy of the checkout, so edits only reach it through another `cta-dev.sh build`.
For options, consult [CTA development environment](docs/content/dev/guides/tools-and-environment/cta-dev.md) and `ci/cta-dev.sh build --help`.
Verify missing-include diagnostics in the configured build environment before changing source code.

### Focused C++ tests

For filtered tests, reuse the runner from a successful build that includes the current changes.
Find the container with `podman ps -a --filter name=cta-build` and check that it matches the checkout and platform.
Inside the container, locate the runner with `find /shared/CTA/build/<platform> -path '*/tests/cta-unit-tests' -type f`.
Run filtered tests from the compile tree containing `tests/`. For example, on EL9 run `tests/cta-unit-tests --gtest_filter='ValidateJwtTestFixture.*'` from `/shared/CTA/build/el9/RPM/BUILD/cta/build`.
Use `--gtest_list_tests` to discover tests. There is no `ctest` registration.
Unit tests are compiled into shared libraries linked into `tests/cta-unit-tests`.
Add new test files to the relevant unit-test library in the component's `CMakeLists.txt`.

### Separate C++ compile trees

The `cta-dev.sh` compile tree above is not a live-source tree, so use it only to run tests, not to iterate on edits.
For repeated targeted builds against the live sources, reuse an existing `build/dev-<platform>` tree when its settings are compatible.
Create a new tree only when a second configuration or repeated targeted builds justify the initial compile.
Reuse the same container, user and cache environment as `cta-dev.sh`.
Check the tree's build type, scheduler, sanitizer and `ENABLE_SCCACHE` settings in `CMakeCache.txt`.
Discover build targets with `ninja -t targets all` in the compile tree.
Preview unexpectedly broad rebuilds with `ninja -n -d explain <targets...>` before proceeding.
Use `cta-dev.sh`'s parallelism (`nproc --ignore=2`) unless resource constraints require less.

For a new tree, configure `/shared/CTA` into `/shared/CTA/build/dev-<platform>` inside the container (`cmake3` on EL9), with `CTA_BUILD_MODE=compile` and a `CTA_VERSION` containing two nonempty parts separated by one hyphen (e.g. `6-dev`).
Set `ENABLE_SCCACHE=ON` unless caching was explicitly disabled.
Match the intended build type and scheduler; use `CTA_SANITIZERS=none` unless sanitizer validation is needed.

The scheduler backend is a build-time choice (`CTA_USE_PGSCHED` in the root `CMakeLists.txt`), and code differs between the objectstore and PostgreSQL configurations.
The PostgreSQL scheduler is replacing the objectstore scheduler, but the objectstore scheduler is still in production: do not regress or remove its support.
Build and test the developer's configured scheduler (`CTA_DEV_SCHEDULER_TYPE` or the platform default) with `cta-dev.sh` first.
When changing `scheduler/` or code that depends on it, also build and test the other scheduler when relevant, in a separate `build/dev-<platform>-<scheduler>` tree with `CTA_USE_PGSCHED` set accordingly.
Never run `cta-dev.sh build --scheduler-type <other>` for this: it cleans and replaces the developer's `build/<platform>/`.

### Deployment and system tests

Local Kubernetes is required for deployment and system tests, but not for compilation or unit tests.
Image builds, deployments and system tests can each take several minutes; a full `cta-dev all client` chain can take upwards of ten minutes.
Choose validation proportional to the change: start with focused builds, unit tests or rendering checks, and run the broader chain when required checks or unresolved integration risks justify it.
Do not run the full chain routinely or repeat it after successful validation without a relevant change or unresolved failure.

`cta-dev.sh deploy`, `up`, and `all` replace the managed deployment and reset its catalogue and scheduler.
Combined commands can start deleting the old deployment before the build succeeds.
Preserve logs, core dumps and other diagnostic evidence before invoking them, and use the intended namespace.
See [deployment options](docs/content/dev/guides/tools-and-environment/cta-dev.md#deployment-options) and [System Tests](docs/content/dev/guides/testing/system-tests.md) for the relevant workflow.

### Formatting and language checks

Follow the relevant [coding conventions](docs/content/dev/guides/conventions/coding/general.md) and configured [Pre-commit Hooks](docs/content/dev/guides/tools-and-environment/pre-commit.md).
For C++ changes, apply `clang-format` and run `clang-format --dry-run -Werror <files...>` before finishing; the tool is available in the build container.
Formatting rules are defined by `.clang-format`.
For Python and Rust changes, follow the [Python](docs/content/dev/guides/conventions/coding/python.md) and [Rust](docs/content/dev/guides/conventions/coding/rust.md) validation guidance.
For GitLab CI changes, follow [GitLab CI Conventions](docs/content/dev/guides/conventions/gitlab.md).
Consult [.gitlab/ci/lint.gitlab-ci.yml](.gitlab/ci/lint.gitlab-ci.yml) for the current CI checks and their environments.

### Verifying Helm charts (`ci/orchestration/helm/`)

The charts are currently CI/development infrastructure, not a documented operator deployment interface.
The CTA services and tools depend on the `common` library chart and share root-level connection and runtime values.
Prefer rendering the actual service chart in `ci/orchestration/helm/cta/` and the affected tools chart with representative values from `ci/orchestration/presets/` and the configuration used by the deployment scripts.
Prepare local chart dependencies first; use a temporary copy when dependency preparation would alter generated files in the checkout.
Do not substitute helper stubs for the real integration when validating a chart change.
Standalone rendering is useful only where the chart supports it.

Parse the rendered YAML and inspect the affected fields, including defaults and overrides when changing configurable values.
Run YAML checks on rendered manifests rather than treating Helm template syntax as plain YAML.
`helm template` verifies template expansion; it does not establish Kubernetes API validity or runtime behavior.
Use appropriate schema checks or deployment/system tests when the change requires them.

## Source constraints

- **Catalogue schema:** `lib/schemas/cta-catalogue-schema/` is a submodule; changes are exceptional and normally undertaken only at a developer's explicit instruction.
  Implement general features against the existing schema rather than assuming it can be changed.
  If a schema change would significantly improve the solution or simplify the implementation, explain the benefit to the developer before proceeding with that change.
  Schema changes require coordinated Liquibase migration work and deployment testing; follow [Schema Development](docs/content/dev/internals/shared-state/catalogue/schema-development.md).
- **C++ naming:** use the `m_` prefix for class data members.
- **Layering:** the common library must not depend on higher layers such as frontend, scheduler or tape-daemon code, regardless of directory layout.
  Move shared types into the common library when needed.
- **Configuration:** TOML loading uses reflection through `lib/cpp/cta-runtime/include/runtime/config/ConfigLoader.hpp`.
  Config fields use snake_case matching the TOML keys; keep `memberCount()` equal to the number of data members.
  Follow [Optional fields and feature activation](docs/content/dev/internals/service-runtime.md#optional-fields-and-feature-activation) when designing or changing configuration fields, defaults, feature gates and their consumers.
- **Errors:** user/configuration errors throw `cta::exception::UserError` with actionable context such as the file path and offending value.
  Shared exceptions belong in `lib/cpp/cta-common/include/common/exception/`; module-specific exceptions belong beside the code that throws them.
- **Test helpers:** prefer `tests/support/TempFile.hpp` and `tests/support/Argv.hpp`, in namespace `unitTests`, over hand-rolled equivalents.
- **Helm configuration:** when a value appears repeatedly in a template, bind it to a template variable once, as with `$jwtRevokeListPath` in `workflow-api`.

### Code comments and documentation

Follow [C++ documentation conventions](docs/content/dev/guides/conventions/coding/cpp.md#documentation) when adding or changing code.
Keep Doxygen comments at declarations brief: describe class purpose and method contracts, adding ownership, errors or thread-safety details only where relevant.
Avoid boilerplate documentation for trivial methods or parameters and duplicating header documentation in implementations.
Use short internal comments beside non-obvious logic to explain intent, assumptions or ordering constraints; do not narrate obvious code.
Update comments when behaviour changes, and wrap code comments at 120 columns, preferring sentence boundaries.

## Change-impact checklist

Use this checklist to identify affected files; update only the parts relevant to the change.
Do not add test exceptions merely to accommodate an inconsistent installation layout.

| When changing… | Check and update, where applicable |
| --- | --- |
| Runtime configuration, CLI options, signals, logging, health or shutdown | Runtime and service tests; example configurations; manuals; systemd units; logrotate rules; container commands; CI Helm templates; lifecycle/system tests; runtime documentation. |
| Services or installed artifacts | CMake install rules; RPM `%files`, dependencies and scriptlets; Debian manifests, control files and scripts; image package lists; `ci/checks/check_installed_layout.sh`; installation CI jobs. |
| User/group identities, permissions or capabilities | Account creation; systemd; container users/directories; CI pod security contexts; logrotate ownership; install/runtime checks. Document upgrade requirements separately. |
| File names, paths or package ownership | Producers and consumers: build/install rules, both package formats, scripts, tests, examples, manuals, documentation links/includes, navigation and relevant REUSE annotations. Search for the old path afterward. |
| Configuration keys or API contracts | Producers, consumers, validation, defaults, examples and compatibility tests. Update reflection metadata such as `memberCount()` where required. |
| Documentation | Read neighbouring pages and the documentation contribution guide; preserve terminology, prose style and audience; update navigation, links, includes and assets when moving content. |

Report the checks actually run and any remaining validation gaps.
Do not use `git diff --check` as evidence that functionality works.

## Documentation changes

Follow [Documentation Changes](docs/content/dev/contributing/documentation.md) and read nearby pages before editing.

For prose-only edits, review the changed text and affected references; do not run the full documentation build routinely.
Build when changing navigation, includes, templates, generation code, or markup whose rendering is uncertain, or when explicitly requested.
After a successful build, repeat it only when subsequent changes affect those checks or a relevant failure remains unresolved.

- Match the surrounding prose and established terminology.
- A code change does not automatically require a documentation change. Update docs only when the reader’s workflow or understanding needs to change. Prefer removing obsolete text over adding explanatory notes.
- Maintain one authoritative explanation; link rather than duplicate it.
- Write documentation and code comments for someone encountering the final design without the conversation history.
  Consolidate explanations introduced or substantially changed for the requested work as the design evolves, rather than appending answers to review questions.
  For pre-existing documentation, prefer targeted corrections needed by the task; broader rewrites require a concrete clarity or correctness problem relevant to the change.
- Keep steady-state operation in deployment/configuration guides and version-specific migration in upgrade guides.
- Keep CI Helm guidance in development/CI documentation, not operator deployment instructions.
- Edit the original manual or example when a documentation page includes it.
- Do not hard-wrap Markdown prose; split naturally at sentence boundaries.

## Licensing

Every file needs REUSE coverage through an appropriate SPDX header, sidecar or `REUSE.toml` annotation.
New source files should use SPDX headers in the file format's comment syntax unless an applicable annotation provides coverage.
Markdown and JSON are covered repository-wide by `REUSE.toml`.
Preserve existing attribution and third-party licensing; follow [Copyright and Licensing](docs/content/dev/guides/conventions/coding/copyright.md).

## Git and approval boundaries

Do not modify vendored code or commit secrets.
Ask before destructive actions not already authorized, formatting-policy changes, or disabling `-Werror` or suppressing compiler warnings.
Routine CMake, package metadata, dependency and CI changes required by the authorized task do not need separate approval; explain material dependency or compatibility changes.

Work on feature branches; changes reach `main` through reviewed merge requests, never direct pushes.
Do not commit unless explicitly asked.
Follow [Changelog Entries](docs/content/dev/contributing/changelog.md) and the contribution guidelines for commit metadata; the MR title and intended final commit title must match and use a prefix accepted by `ci/danger/Dangerfile`.
For commits containing substantial AI assistance, add an `Assisted-by` trailer accurately identifying the tool and model; do not guess an unavailable model identifier.

## Task-specific references

Read these when the change touches the corresponding area:

- Packaging: [CTA RPM conventions](docs/content/dev/guides/conventions/rpm-packaging.md) and [Debian packaging](packaging/deb/README.md).
- Service lifecycle and permissions: installed `systemd.exec`, `sysusers.d` and `logrotate` manuals matching the target platform; Debian's `debhelper` and `dh_installsystemd` manuals for package integration.
