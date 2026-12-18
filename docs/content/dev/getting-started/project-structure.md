# CTA Project Structure

This page is a short map of the CTA repository. Paths are relative to the repository root. For component responsibilities, see the [component overview](../../concepts/components/index.md); for implementation details, see [Internals](../internals/index.md).

## Direction of the layout

The planned structure separates reusable libraries, command-line tools, and service applications:

| Path | Intended contents |
| --- | --- |
| `lib/<language>/<library>/` | Reusable libraries, grouped by implementation language. |
| `tools/` | Command-line tools. |
| `app/` | Service applications. |

This reorganization is not yet complete. The map below describes where code lives in the current checkout. Some tooling in the wider CTA ecosystem is maintained in separate repositories.

## Current source layout

| Path | Contents |
| --- | --- |
| `app/` | Service applications, such as the administrative and workflow APIs and the media changer daemon. |
| `scheduler/` | Scheduling logic, jobs, mounts, and backend implementations in `OStoreDB/` and `rdbms/`. |
| `taped/` | Tape daemon, sessions, drive access, SCSI, tape files, and recommended access order. |
| `app/cta-maintd/` | Maintenance daemon and background work. |
| `lib/cpp/cta-common/` | Shared types and utilities, including identities, logging, and checksums. |
| `rdbms/` | Shared relational database access. This is distinct from catalogue and scheduler implementations in their own `rdbms/` directories. |
| `lib/` | Reusable libraries grouped by language, plus shared schema definitions under `lib/schemas/`. |
| `tools/` | Administrative and diagnostic command-line tools, including `cta-admin`, `cta-cli`, and `cta-udev`. |

## Build, tests, and documentation

| Path | Contents |
| --- | --- |
| `CMakeLists.txt`, `cmake/`, and `project.json` | Build configuration, helpers, and shared project metadata. Components also have their own `CMakeLists.txt`. |
| `packaging/` | Package templates and service integration files, such as systemd units. |
| `docker/` | Platform-specific CTA images in `cta/`, shared CI images in `pipeline/`, and container registry configuration. |
| `scripts/` | Build scripts, Git utilities, shared shell helpers and generators for `project.json`. Component-specific generators live in the owning component’s `scripts/` directory. |
| `ci/` | Development tooling, deployment orchestration, and automation. `ci/cta-dev.sh` is the local development entry point. |
| `tests/` | Shared C++ test runners in `runners/`, helpers in `support/`, and dynamic-analysis infrastructure in `analysis/`. Component tests also live beside their implementation or in component-local test directories. |
| `ci/system_tests/` | Python/pytest tests for deployed CTA instances. |
| `.gitlab-ci.yml` and `.gitlab/ci/` | GitLab pipeline configuration and jobs. |
| `.pre-commit-config.yaml` | Local contribution checks. |
| `docs/` | Documentation. |
| `zensical.toml` | Docs site navigation and build configuration. |

Use [cta-dev Reference](../guides/tools-and-environment/cta-dev.md), [Testing CTA](../guides/testing/index.md), and [Documentation Changes](../contributing/documentation.md) for task-specific guidance.

## Submodules and generated files

CTA pins four Git submodules to specific commits.

- `lib/schemas/cta-catalogue-schema/`
- `lib/cpp/cta-grpc-server/third_party/jwt-cpp/`
- `lib/schemas/eos-grpc-proto/`
- `lib/schemas/cta-proto/`

Initialize them using the [checkout instructions](prerequisites.md#clone-the-repository).

The build directory `build/` contains generated output and build state. Edit the source definitions or templates rather than generated files; for example, protobuf/gRPC code is generated from protocol definitions, and files ending in `.in` are build templates.
