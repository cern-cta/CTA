#!/bin/bash

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -eo pipefail

# =========================================================================
#  Configuration
# =========================================================================

# Constants
script_dir="$(dirname "$(realpath "${BASH_SOURCE[0]}")")"
readonly script_dir

for required_command in curl jq git python3; do
  if ! command -v "$required_command" >/dev/null 2>&1 || ! "$required_command" --version >/dev/null 2>&1; then
    echo "ERROR: Required command '$required_command' is missing or unusable." >&2
    exit 1
  fi
done
if ! project_root=$(git -C "$script_dir" rev-parse --show-toplevel 2>/dev/null); then
  echo "ERROR: Could not locate the CTA Git worktree containing '$script_dir'." >&2
  exit 1
fi
readonly project_root

# shellcheck disable=SC2207
readonly available_tests=(
  setup
  verification
  teardown
  $(for f in ${project_root}/ci/system_tests/tests/*_test.py; do basename "$f" _test.py; done)
)
# Honour UV_PROJECT_ENVIRONMENT so the devcontainer keeps its own interpreter instead of the host-shared .venv.
readonly venv_dir="${UV_PROJECT_ENVIRONMENT:-${project_root}/.venv}"
readonly program_name="cta-dev"
readonly debug_profile_file="${project_root}/ci/orchestration/manifests/cta-debug-profile.yaml"

readonly local_image_registry="localhost"
ci_image_registry=$(jq -r .dev.ctaImageRegistry "${project_root}/project.json")
readonly ci_image_registry

# Global
platform=$(jq -r .dev.defaultPlatform "${project_root}/project.json")
scheduler_type=""
oracle_support="false"
enable_internal_repos=true
internal_repos_forced_public=false
namespace="dev"
# Neutral source version; native packaging adds its revision separately.
cta_version=$(python3 "${project_root}/scripts/build/cta_version.py")
cta_image_tag=""

# Build
build_container_restarted=false
reset=false
refresh_build_container=false
clean_build_dirs=false
enable_sccache=true
skip_debug_packages=true
skip_unit_tests=true
force_install=false
sanitizers="none"
extra_telemetry=false
build_generator="Ninja"
cmake_build_type=$(jq -r .dev.defaultBuildType "${project_root}/project.json")

# Images
enable_debug_image=false

# Deploy
cta_image_registry=""
catalogue_secret=""
scheduler_secret=""
reset_catalogue=false
reset_scheduler=false
disk_system=eos
dcache_image_repository=""
dcache_image_tag=""
dcache_values=()
local_telemetry=false
eos_image_repository=""
eos_image_tag=""
infra_config=()
no_default_infra=false
cta_overrides=()
eos_values=()
extra_deployment_options=()

stage_names=()
stage_durations=()
namespace_deletion_pid=""
namespace_deletion_log=""

source "${project_root}/scripts/lib/log_utils.sh"

# Check whether an explicit container image tag has a valid format.
cta_image_tag_is_valid() {
  [[ "$1" =~ ^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$ ]]
}

# Load and validate optional worktree defaults from ci/.cta-dev.env.
load_cta_dev_env() {
  local -r env_file="${script_dir}/.cta-dev.env"
  [[ -f "$env_file" ]] || return 0

  local line key value quote
  local line_number=0
  while IFS= read -r line || [[ -n "$line" ]]; do
    line_number=$((line_number + 1))
    line=${line%$'\r'}
    [[ "$line" =~ ^[[:space:]]*(#.*)?$ ]] && continue

    if [[ ! "$line" =~ ^[[:space:]]*([A-Z][A-Z0-9_]*)[[:space:]]*=(.*)$ ]]; then
      die "Invalid configuration in ${env_file}:${line_number}: expected KEY=VALUE."
    fi

    key=${BASH_REMATCH[1]}
    value=${BASH_REMATCH[2]}
    value=${value#"${value%%[![:space:]]*}"}
    value=${value%"${value##*[![:space:]]}"}

    quote=${value:0:1}
    if [[ "$quote" == '"' || "$quote" == "'" ]]; then
      if [[ ${#value} -lt 2 || "${value: -1}" != "$quote" ]]; then
        die "Invalid configuration in ${env_file}:${line_number}: unmatched quote."
      fi
      value=${value:1:${#value}-2}
    elif [[ "$value" == *'"'* || "$value" == *"'"* ]]; then
      die "Invalid configuration in ${env_file}:${line_number}: unmatched quote."
    fi

    case "$key" in
      CTA_DEV_SCHEDULER_TYPE)
        [[ "$value" == objectstore || "$value" == pgsched ]] || \
          die "Invalid value for ${key} in ${env_file}:${line_number}: expected objectstore or pgsched."
        scheduler_type=$value
        ;;
      CTA_DEV_ORACLE_SUPPORT)
        [[ "$value" == true || "$value" == false ]] || \
          die "Invalid value for ${key} in ${env_file}:${line_number}: expected true or false."
        oracle_support=$value
        ;;
      CTA_DEV_INTERNAL_REPOS)
        [[ "$value" == true || "$value" == false ]] || \
          die "Invalid value for ${key} in ${env_file}:${line_number}: expected true or false."
        enable_internal_repos=$value
        [[ $value == false ]] && internal_repos_forced_public=true
        ;;
      CTA_DEV_PLATFORM)
        jq -e --arg platform "$value" '.platforms | has($platform)' "${project_root}/project.json" >/dev/null || \
          die "Invalid value for ${key} in ${env_file}:${line_number}: unsupported platform '${value}'."
        platform=$value
        ;;
      CTA_DEV_BUILD_GENERATOR)
        [[ "$value" == Ninja || "$value" == "Unix Makefiles" ]] || \
          die "Invalid value for ${key} in ${env_file}:${line_number}: expected Ninja or Unix Makefiles."
        build_generator=$value
        ;;
      CTA_DEV_CMAKE_BUILD_TYPE)
        [[ "$value" == Release || "$value" == Debug || "$value" == RelWithDebInfo || "$value" == MinSizeRel ]] || \
          die "Invalid value for ${key} in ${env_file}:${line_number}: expected Release, Debug, RelWithDebInfo, or MinSizeRel."
        cmake_build_type=$value
        ;;
      CTA_DEV_CTA_VERSION)
        cta_version=$value
        ;;
      CTA_DEV_NAMESPACE)
        [[ -n "$value" ]] || die "Invalid value for ${key} in ${env_file}:${line_number}: must not be empty."
        namespace=$value
        ;;
      *)
        die "Unknown configuration key '${key}' in ${env_file}:${line_number}."
        ;;
    esac
  done < "$env_file"
}

# =========================================================================
#  Help
# =========================================================================

# Print the shared options included in command help.
global_options_help() {
  cat <<EOF
Global options:
  -h, --help                             Show this help.
      --platform <platform>              Platform to build for. Defaults to project.json.
      --scheduler-type <type>            Scheduler backend [objectstore, pgsched].
      --enable-oracle-support            Build packages and images with Oracle support.
      --cta-version <version>            Neutral CTA source version, defaults to '$cta_version'.
                                         Build suffixes and native packaging revisions are added automatically.
      --use-public-repos                 Force public package repositories. By default, CERN internal
                                         repos are used when they are reachable.
EOF
}

# Print the command overview and general usage.
usage() {
  cat <<EOF

Developer workflow utility for CTA. This script orchestrates the local
development workflow for CTA. Commands can be executed independently or
combined into a complete development pipeline.

  [1. BUILD PACKAGES]         [2. BUILD IMAGES]              [3. DEPLOY SETUP]
  +--------------------+      +-----------------------+      +-------------------+
  | Compile source in  |      | Use the packages to   |      | Deploy a CTA test |
  | a persistent build | ---> | build the container   | ---> | instance on the   |
  | container          |      | container images      |      | local K8s cluster |
  +--------------------+      +-----------------------+      +-------------------+
           build                       images                       deploy
             \___________________________  ___________________________/
                                         \/
                                up: build + images + deploy
                             debug: up + symbols + debug image
                                all: up + system tests

Per-worktree defaults can be configured in ${script_dir}/.cta-dev.env.
Command-line options override configured defaults.

Usage:
  $(basename "$0") <command> [global-options] [command-options]

Commands:
  build      Build CTA packages inside a persistent build container.
  images     Build container images from the generated packages.
  deploy     Deploy a local CTA development instance.
  test       Run a system test.

  up         Equivalent to: build > images > deploy.
  debug      Equivalent to up, with debug packages and the cta-debug image.
  all        Equivalent to: build > images > deploy > test.

  install    Creates a symlink to invoke this script using '$program_name'.
  help       Show this help.

$(global_options_help)

Run the following for command-specific options:

  $(basename "$0") <command> --help

EOF
exit 1
}

# Print help for building CTA packages.
usage_build() {
  cat <<EOF

Build CTA packages inside a persistent build container.

The build container is reused across invocations to speed up incremental
development. Use --reset to recreate it from scratch.
Tests are compiled but not packaged; the debug workflow also packages tests.

Usage:
  $(basename "$0") build [options]

Options:
  -r, --reset                            Recreate the persistent build container
                                         and clean build/<platform>/.
      --refresh-build-container          Recreate the build container while preserving
                                         build output, then rerun CMake.
      --clean-build-dirs                 Remove build/<platform>/.
      --build-generator <generator>      CMake generator
                                         ["Unix Makefiles", "Ninja"].
      --cmake-build-type <type>          Release, Debug, RelWithDebInfo,
                                         or MinSizeRel.
      --disable-sccache                  Disable sccache.
      --enable-unit-tests                Run compiled unit tests without packaging them.
      --sanitizers <mode>                none, address, undefined, address,undefined, or thread.
      --force-install                    Force source package installation.

$(global_options_help)

EOF
exit 1
}

# Print help for building CTA container images.
usage_images() {
  cat <<EOF

Build CTA container images from the locally generated packages.

Will build a single Docker image per CTA service.
All images are built in parallel.
After a successful build, local images are loaded into each available local Kubernetes runtime.
If no local runtime is available, the images remain in Podman and loading is skipped.
Rerun this command after recreating a local cluster to load its images again.

Usage:
  $(basename "$0") images [options]

The images command has no options of its own: the images are tagged with the
CTA version.

$(global_options_help)

EOF
exit 1
}

# Print help for building and deploying a debugging environment.
usage_debug() {
  cat <<EOF

Build and deploy CTA with matching debug packages and a cta-debug image.

This replaces the current deployment, including pods and core dumps stored in
their ephemeral /var/log/tmp volumes. Run it before reproducing a crash.

Usage:
  $(basename "$0") debug [options]

The debug command accepts the same build, image, and deployment options as up.
It keeps the configured CMake build type (RelWithDebInfo by default).

$(global_options_help)

EOF
exit 1
}

# Print deployment options and usage.
usage_deploy() {
  cat <<EOF

Deploy a local CTA development instance.

An existing deployment is replaced only when it was created by CTA tooling.
Local images must already be loaded into the cluster by the images command.

Usage:
  $(basename "$0") deploy [options]

Options:
      --namespace <ns>                   Kubernetes namespace.
                                         Defaults to dev.
      --catalogue-secret <name>          Read catalogue connection settings from cta-catalogue.conf
                                         in Kubernetes Secret <name>.
      --scheduler-secret <name>          Read scheduler connection settings from cta-scheduler.conf
                                         in Kubernetes Secret <name>.
      --reset-catalogue                  Reset the catalogue even when a connection Secret is supplied.
      --reset-scheduler                  Reset the scheduler even when a connection Secret is supplied.
      --copy-secret <name>               Copy an additional Kubernetes Secret into the deployment
                                         namespace (repeatable).
      --infra-values <path>              Override default infrastructure values (repeatable).
      --no-default-infra                 Skip default catalogue and scheduler provisioning.
      --virtual-drives                   Use filesystem-backed tape drives without mhvtl or hardware.
      --cta-values <path>                Helm values for CTA services and administration tools (repeatable).
      --eos-values <path>                Helm values for EOS (repeatable).
      --eos-image-repository <r>         EOS image repository.
      --eos-image-tag <tag>              EOS image tag.
      --cta-image-tag <tag>              Deploy the images with this tag instead of
                                         the ones built locally for the CTA version,
                                         for example an image tag built by the CI.
                                         Cannot be combined with --cta-version.
      --cta-image-registry <reg>         Registry to deploy the CTA images from.
                                         Defaults to ${local_image_registry}, or to
                                         ${ci_image_registry} when --cta-image-tag
                                         is given.
      --dcache-image-repository <r>      dCache image repository.
      --dcache-image-tag <tag>           dCache image tag.
      --dcache-values <path>             Helm values for dCache (repeatable).
      --disk-system <eos|dcache|none>    Disk system to deploy (default: eos).
      --local-telemetry                  Deploy a local collector and Prometheus.

$(global_options_help)

EOF
exit 1
}

# List the available system tests and lifecycle stages.
print_available_tests() {
  printf 'Available tests:\n'
  printf '  %s\n' "${available_tests[@]}"
}

# Print system-test usage, available tests, and pytest examples.
usage_test() {
  cat <<EOF

Usage:
  $(basename "$0") test [test] [pytest-options...]

Run a system test.

Note that any options passed AFTER the test name are forwarded to pytest.
If no test is specified, an interactive menu is displayed.

$(print_available_tests)

Examples:
  $(basename "$0") test
  $(basename "$0") test client
  $(basename "$0") test setup
  $(basename "$0") test verification
  $(basename "$0") test teardown
  $(basename "$0") test client --teardown-first
  $(basename "$0") test client --ff # Resume from the previous failure
  $(basename "$0") test client --lf # Run only the failed tests again
  $(basename "$0") test client -k test_simple_archive_retrieve

Setup, verification and teardown are included when running a test suite.
Any additional arguments are passed directly to pytest.
For additional pytest help, navigate to ci/system_tests and run pytest --help

Options:
      --namespace <ns>                   Kubernetes namespace. Defaults to dev.

$(global_options_help)

EOF
exit 1
}

# =========================================================================
#  Option parsing
# =========================================================================

# Report an invalid argument and exit with an error.
unsupported_argument() {
    local message="$1"
    log_error "Invalid option(s) provided:"
    echo
    echo "    ${message}"
    echo
    echo "See --help for additional information."
    exit 1

}

# Reject an option when the current command does not support it.
require_command() {
    local option="$1"
    local command="$2"
    shift 2

    local allowed
    for allowed in "$@"; do
        [[ "$allowed" == "$command" ]] && return
    done

    unsupported_argument "${option} is only valid for the following commands: $*"
}

# Parse and validate command options, forwarding test arguments to pytest.
parse_options() {
  local command="$1"
  # Only needed to reject the mutually exclusive version and image tag options.
  local cta_version_provided=false
  local cta_image_tag_provided=false
  shift

  while [[ $# -gt 0 ]]; do
    # Everything after the optional test name belongs to pytest.
    if [[ "$command" == "test" || "$command" == "all" ]]; then
      if [[ -z "${selected_test}" && "$1" != -* ]]; then
        selected_test="$1"

        local test_found=false
        local test
        for test in "${available_tests[@]}"; do
          [[ "$test" == "$selected_test" ]] && test_found=true
        done

        if [[ $test_found == false ]]; then
          log_error "Unknown test: ${selected_test}"
          echo
          print_available_tests
          echo
          echo "Example: ${program_name} test client"
          echo "Run '$(basename "$0") test' to choose a test interactively."
          exit 1
        fi

        shift
        pytest_args=("$@")
        break
      fi
    fi

    case "$1" in
      -h|--help)
        show_help=true
        ;;

      # =========================================================================
      #  Global options
      # =========================================================================

      --enable-oracle-support)
        oracle_support="true"
        ;;
      --use-public-repos)
        enable_internal_repos=false
        internal_repos_forced_public=true
        ;;
      --platform)
        platform="$2"
        shift
        ;;
      --scheduler-type)
        scheduler_type="$2"
        shift
        ;;
      --cta-version)
        require_command "$1" "$command" build images deploy up debug all
        cta_version="$2"
        cta_version_provided=true
        shift
        ;;

      # =========================================================================
      #  Build options
      # =========================================================================

      -r|--reset)
        require_command "$1" "$command" build up debug all
        reset=true
        clean_build_dirs=true
        ;;
      --clean-build-dirs)
        require_command "$1" "$command" build up debug all
        clean_build_dirs=true
        ;;
      --refresh-build-container)
        require_command "$1" "$command" build up debug all
        refresh_build_container=true
        ;;
      --disable-sccache)
        require_command "$1" "$command" build up debug all
        enable_sccache=false
        ;;
      --enable-unit-tests)
        require_command "$1" "$command" build up debug all
        skip_unit_tests=false
        ;;
      --force-install)
        require_command "$1" "$command" build up debug all
        force_install=true
        ;;
      --sanitizers)
        require_command "$1" "$command" build up debug all
        [[ $# -gt 1 ]] || unsupported_argument "--sanitizers requires a mode"
        sanitizers="$2"
        shift
        ;;
      --extra-telemetry)
        require_command "$1" "$command" build up debug all
        extra_telemetry=true
        ;;
      --build-generator)
        require_command "$1" "$command" build up debug all
        build_generator="$2"
        shift
        ;;
      --cmake-build-type)
        require_command "$1" "$command" build up debug all
        cmake_build_type="$2"
        shift
        ;;

      # =========================================================================
      #  Image options
      # =========================================================================

      # =========================================================================
      #  Deploy options
      # =========================================================================

      # Only deploy takes an image tag: every other command builds the images it deploys, and
      # those are always tagged with the CTA version.
      --cta-image-tag)
        require_command "$1" "$command" deploy
        cta_image_tag="$2"
        cta_image_tag_provided=true
        shift
        ;;
      --cta-image-registry)
        require_command "$1" "$command" deploy
        cta_image_registry="$2"
        shift
        ;;
      --disk-system)
        require_command "$1" "$command" deploy up debug all
        case "${2:-}" in
          eos|dcache|none) disk_system=$2 ;;
          *) unsupported_argument "--disk-system requires one of [eos, dcache, none]." ;;
        esac
        shift
        ;;
      --local-telemetry)
        require_command "$1" "$command" deploy up debug all
        local_telemetry=true
        ;;
      --eos-image-repository)
        require_command "$1" "$command" deploy up debug all
        eos_image_repository="$2"
        shift
        ;;
      --eos-image-tag)
        require_command "$1" "$command" deploy up debug all
        eos_image_tag="$2"
        shift
        ;;
      --dcache-image-tag)
        require_command "$1" "$command" deploy up debug all
        dcache_image_tag="$2"
        shift
        ;;
      --dcache-values)
        require_command "$1" "$command" deploy up debug all
        dcache_values+=(--dcache-values "$2")
        shift
        ;;
      --dcache-image-repository)
        require_command "$1" "$command" deploy up debug all
        dcache_image_repository="$2"
        shift
        ;;
      --catalogue-secret|--scheduler-secret)
        require_command "$1" "$command" deploy up debug all
        [[ -n ${2:-} && ${#2} -le 253 && $2 =~ ^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$ ]] ||
          unsupported_argument "$1 requires a Kubernetes Secret name"
        case "$1" in
          --catalogue-secret) catalogue_secret=$2 ;;
          --scheduler-secret) scheduler_secret=$2 ;;
        esac
        shift
        ;;
      --reset-catalogue|--reset-scheduler)
        require_command "$1" "$command" deploy up debug all
        case "$1" in
          --reset-catalogue) reset_catalogue=true ;;
          --reset-scheduler) reset_scheduler=true ;;
        esac
        ;;
      --copy-secret)
        require_command "$1" "$command" deploy up debug all
        extra_deployment_options+=(--copy-secret "$2")
        shift
        ;;
      --virtual-drives)
        require_command "$1" "$command" deploy up debug all
        extra_deployment_options+=(--virtual-drives)
        ;;
      --no-default-infra)
        require_command "$1" "$command" deploy up debug all
        no_default_infra=true
        ;;
      --infra-values)
        require_command "$1" "$command" deploy up debug all
        infra_config+=(--infra-values "$2")
        shift
        ;;
      --cta-values)
        require_command "$1" "$command" deploy up debug all
        cta_overrides+=(--cta-values "$2")
        shift
        ;;
      --eos-values)
        require_command "$1" "$command" deploy up debug all
        eos_values+=(--eos-values "$2")
        shift
        ;;
      --namespace)
        require_command "$1" "$command" deploy up debug all test all
        namespace="$2"
        shift
        ;;

      *)
        unsupported_argument "Unsupported argument: $1"
        ;;
    esac
    shift
  done

  if [[ "$cmake_build_type" != "Release" && "$cmake_build_type" != "Debug" && "$cmake_build_type" != "RelWithDebInfo" && "$cmake_build_type" != "MinSizeRel" ]]; then
    unsupported_argument "--cmake-build-type is \"$cmake_build_type\" but must be one of [Release, Debug, RelWithDebInfo, or MinSizeRel]."
  fi

  jq -e --arg platform "$platform" '.platforms | has($platform)' "${project_root}/project.json" >/dev/null || \
    unsupported_argument "Unsupported platform '${platform}'."

  # Resolve defaults after both the environment file and command-line overrides.
  if [[ -z "$scheduler_type" ]]; then
    case "$platform" in
      debian13) scheduler_type=pgsched ;;
      *) scheduler_type=objectstore ;;
    esac
  fi

  if [[ "$platform" == debian13 ]]; then
    [[ "$scheduler_type" == pgsched && "$oracle_support" == false ]] || \
      unsupported_argument "Debian 13 requires --scheduler-type pgsched and Oracle support disabled."
    enable_internal_repos=false
    internal_repos_forced_public=true

    # Debian deployments are not supported yet; fail before replacing the managed deployment.
    case "$command" in
      up|debug|all)
        unsupported_argument "Debian 13 supports package and image builds only; use 'cta-dev build' or 'cta-dev images'."
        ;;
    esac
  fi

  case "$sanitizers" in
    none|address|undefined|address,undefined|thread) ;;
    *) unsupported_argument "--sanitizers must be none, address, undefined, address,undefined, or thread" ;;
  esac

  if [[ "$scheduler_type" != "objectstore" ]] && [[ "$scheduler_type" != "pgsched" ]]; then
    unsupported_argument "--scheduler-type is \"$scheduler_type\" but must be one of [objectstore, pgsched]."
  fi

  catalogue_type=postgres
  if [[ "$oracle_support" == true ]]; then
    catalogue_type=oracle
  fi

  if [[ $cta_version_provided == true && $cta_image_tag_provided == true ]]; then
    unsupported_argument "--cta-version and --cta-image-tag cannot be combined: the CTA version already determines the image tag. Pass --cta-version to deploy a locally built version, or --cta-image-tag to deploy an image built elsewhere."
  fi

  if [[ $cta_image_tag_provided == true ]]; then
    cta_image_tag_is_valid "$cta_image_tag" || \
      unsupported_argument "--cta-image-tag is \"$cta_image_tag\" but may contain only letters, numbers, dots, underscores, and hyphens, must not start with a dot or hyphen, and may be at most 128 characters long."
  else
    cta_image_tag=$(python3 "${project_root}/scripts/build/cta_version.py" image "$cta_version" "$platform" "$scheduler_type" "$catalogue_type")
  fi

  # An explicit image tag refers to an image built elsewhere, most commonly by the CI. Without
  # one, the images come from the local build.
  if [[ -z $cta_image_registry ]]; then
    if [[ $cta_image_tag_provided == true ]]; then
      cta_image_registry="$ci_image_registry"
    else
      cta_image_registry="$local_image_registry"
    fi
  fi

}

# Use public repositories when CERN repositories are disabled or unreachable.
detect_internal_repos() {
  # A false value is an explicit request from --use-public-repos or .cta-dev.env.
  [[ $enable_internal_repos == true ]] || return 0

  local probe_url
  case "$platform" in
    el10)
      probe_url="https://cta-public-repo.web.cern.ch/testing/cta-6/el10/cta-dependencies/x86_64/repodata/repomd.xml"
      ;;
    el9)
      probe_url="https://cta-ci-repo.web.cern.ch/cta-ci-repo/RPMs/others/el9/x86_64/repodata/repomd.xml"
      ;;
    *)
      log_task "No CERN internal repository is configured for platform '${platform}'; using public repositories."
      enable_internal_repos=false
      return 0
      ;;
  esac
  if curl --fail --silent \
      --connect-timeout 3 \
      --max-time 5 \
      --output /dev/null \
      "$probe_url" 2>/dev/null; then
    log_task "CERN internal package repositories are reachable."
  else
    enable_internal_repos=false
    log_warn "CERN internal package repositories are unreachable; using public repositories."
  fi
}

# Print the source or binary package directory for the selected platform.
package_directory() {
  local -r package_kind="$1"

  case "${platform}:${package_kind}" in
    el9:source|el10:source) echo "RPM/SRPMS" ;;
    el9:binary|el10:binary) echo "RPM/RPMS/x86_64" ;;
    debian13:source|debian13:binary) echo "DEB" ;;
    *) die "No ${package_kind} package directory is configured for platform '${platform}'." ;;
  esac
}

# Require an installed and usable Podman runtime.
validate_podman() {
  command -v podman >/dev/null 2>&1 \
    || die "Podman is required to use cta-dev."
  podman info >/dev/null 2>&1 \
    || die "Podman is installed but unusable. Check your Podman configuration."
}

# Check whether minikube or k3s is installed.
local_kubernetes_available() {
  command -v minikube >/dev/null 2>&1 || command -v k3s >/dev/null 2>&1
}

# Refuse to replace an existing namespace unless CTA tooling manages it.
ensure_namespace_owned() {
  local owner
  if kubectl get namespace "$namespace" >/dev/null 2>&1; then
    owner=$(kubectl get namespace "$namespace" -o 'jsonpath={.metadata.labels.app\.kubernetes\.io/managed-by}')
    [[ $owner == cta-create-instance ]] || \
      die "Refusing to replace namespace '$namespace': it is not managed by CTA tooling. Delete it manually with: kubectl delete namespace '$namespace'"
  fi
}

# Check whether the named Podman container exists.
container_exists() {
  local -r container_name="$1"
  podman container exists "$container_name"
}

# Print the current state of the named Podman container.
container_status() {
  local -r container_name="$1"
  podman container inspect --format '{{.State.Status}}' "$container_name" 2>/dev/null
}

# Remove a Podman container, retrying until it disappears.
remove_container() {
  local -r container_name="$1"
  local attempt

  for ((attempt = 0; attempt < 5; attempt++)); do
    container_exists "$container_name" || return 0
    podman rm -f "$container_name" >/dev/null 2>&1 || true
    sleep 0.2
  done

  container_exists "$container_name" && return 1
  return 0
}

# Warn about stale or unlabelled containers without changing the reuse policy.
warn_build_dockerfile_changed() {
  local -r container_name="$1"
  local -r expected_fingerprint="$2"
  local recorded_fingerprint

  if ! recorded_fingerprint=$(podman container inspect "$container_name" \
      | jq -r '.[0].Config.Labels["ch.cern.cta.build-dockerfile-sha256"] // empty'); then
    log_warn "Could not check build Dockerfile freshness for '${container_name}'."
  elif [[ -z $recorded_fingerprint ]]; then
    log_warn "Build container has no Dockerfile fingerprint; freshness cannot be checked. Run 'cta-dev build --platform ${platform} --refresh-build-container' to recreate it with one."
  elif [[ $recorded_fingerprint != "$expected_fingerprint" ]]; then
    log_warn "Build Dockerfile has changed since this container was created. If you encounter build issues, run 'cta-dev build --platform ${platform} --refresh-build-container'."
  fi
}

# Serialize the effective build configuration as JSON for reuse checks.
create_build_configuration() {
  local -r cta_proto_version="$1"
  local -r num_jobs="$2"

  local project_fingerprint
  # Dependency pins are inputs even when the command-line options are unchanged.
  project_fingerprint=$(sha256sum "${project_root}/project.json" | cut -d ' ' -f 1) \
    || die "Failed to fingerprint project.json."

  jq -cn \
    --arg projectFingerprint "$project_fingerprint" \
    --arg platform "$platform" \
    --arg schedulerType "$scheduler_type" \
    --argjson oracleSupport "$oracle_support" \
    --arg buildGenerator "$build_generator" \
    --arg cmakeBuildType "$cmake_build_type" \
    --argjson enableSccache "$enable_sccache" \
    --argjson buildTestPackages "$enable_debug_image" \
    --argjson skipDebugPackages "$skip_debug_packages" \
    --argjson skipUnitTests "$skip_unit_tests" \
    --arg sanitizers "$sanitizers" \
    --argjson extraTelemetry "$extra_telemetry" \
    --arg ctaVersion "$cta_version" \
    --arg ctaProtoVersion "$cta_proto_version" \
    --argjson jobs "$num_jobs" \
    --argjson internalRepos "$enable_internal_repos" \
    '{projectFingerprint: $projectFingerprint, platform: $platform, schedulerType: $schedulerType, oracleSupport: $oracleSupport,
      buildGenerator: $buildGenerator, cmakeBuildType: $cmakeBuildType,
      enableSccache: $enableSccache, buildTestPackages: $buildTestPackages, buildDebugPackages: ($skipDebugPackages | not),
      sanitizers: $sanitizers, runUnitTests: ($skipUnitTests | not),
      extraTelemetry: $extraTelemetry, ctaVersion: $ctaVersion,
      ctaProtoVersion: $ctaProtoVersion, jobs: $jobs, internalRepos: $internalRepos}'
}

# Atomically record the build configuration and success status.
write_build_state() {
  local -r configuration_json="$1"
  local -r build_successful="$2"
  local -r state_directory="${project_root}/build/.cta-dev-state"
  local -r build_state_file="${state_directory}/${platform}.json"
  local temporary_state_file

  mkdir -p "$state_directory"
  temporary_state_file=$(mktemp "${build_state_file}.XXXXXX")
  jq -cn \
    --argjson configuration "$configuration_json" \
    --argjson buildSuccessful "$build_successful" \
    '{configuration: $configuration, buildSuccessful: $buildSuccessful}' \
    >"$temporary_state_file"
  mv -f "$temporary_state_file" "$build_state_file"
}

# =========================================================================
#  Commands
# =========================================================================

# Build CTA packages in a reusable container, refreshing configuration and dependencies as needed.
build_cta() {
  cd "$project_root"

  # Constants
  local cta_proto_version
  if ! cta_proto_version=$(git -C "$project_root/lib/schemas/cta-proto" --git-dir=.git describe --tags --always 2>/dev/null); then
    log_error "Could not determine the cta-proto version. Run 'git submodule update --init' and try again."
    return 1
  fi
  readonly cta_proto_version
  local -r build_state_file="${project_root}/build/.cta-dev-state/${platform}.json"
  local -r legacy_build_state_file="${project_root}/.cta-dev-build-state.json"
  local -r build_image_name="cta-build-image-${platform}"
  local -r build_container_name="cta-build${project_root//\//-}-${platform}"
  local -r mount_basedir="/shared/CTA"
  local -r num_jobs=$(nproc --ignore=2)
  local build_command=(podman build)
  if [[ $platform == el9 || $platform == el10 ]]; then
    build_command+=(--build-arg WITH_CLANG_TOOLS=1)
  fi
  local -r build_dockerfile="docker/cta/${platform}/build.Dockerfile"
  local dockerfile_fingerprint
  # Record the Dockerfile contents, including uncommitted edits.
  dockerfile_fingerprint=$(sha256sum "$build_dockerfile" | cut -d ' ' -f 1) \
    || die "Failed to fingerprint build Dockerfile."

  local rebuild_source_packages=false
  local reinstall_source_packages=false
  local automatic_clean_build_dirs=false
  local state_is_valid=false
  local state_matches_configuration=false
  local previous_build_successful=false
  local build_output_exists=false
  local previous_build_state_json=""
  local previous_configuration_json=""
  local previous_internal_repos=""
  local build_configuration_json

  [[ -d "${project_root}/build/${platform}" ]] && build_output_exists=true

  # Import legacy state only for its recorded platform; a newer platform file always takes precedence.
  local state_source="$build_state_file"
  if [[ ! -e "$build_state_file" && -f "$legacy_build_state_file" ]]; then
    state_source="$legacy_build_state_file"
  fi
  if [[ -f "$state_source" ]]; then
    previous_build_state_json=$(jq -ce --arg platform "$platform" '
      select((.configuration | type == "object")
        and (.configuration.platform == $platform)
        and (.buildSuccessful | type == "boolean"))' "$state_source" 2>/dev/null) \
      || previous_build_state_json=""
  fi
  if [[ -n $previous_build_state_json && $state_source == "$legacy_build_state_file" ]]; then
    write_build_state "$(jq -c '.configuration' <<<"$previous_build_state_json")" \
      "$(jq -r '.buildSuccessful' <<<"$previous_build_state_json")"
    rm -f "$legacy_build_state_file"
  fi

  if [[ -n $previous_build_state_json ]]; then
    state_is_valid=true
    previous_configuration_json=$(jq -c '.configuration' <<<"$previous_build_state_json")
    previous_build_successful=$(jq -r '.buildSuccessful' <<<"$previous_build_state_json")
    previous_internal_repos=$(jq -r '.internalRepos | booleans' <<<"$previous_configuration_json")
  fi

  # Reuse the last effective mode until dependency installation requires a fresh probe.
  if [[ $internal_repos_forced_public == false && -n $previous_internal_repos ]]; then
    enable_internal_repos=$previous_internal_repos
  fi
  build_configuration_json=$(create_build_configuration "$cta_proto_version" "$num_jobs")

  if [[ $state_is_valid == true ]] \
      && jq -e --argjson previous "$previous_configuration_json" '. == $previous' \
        <<<"$build_configuration_json" >/dev/null; then
    state_matches_configuration=true
  fi

  if [[ $state_is_valid == true ]]; then
    local field old_value new_value
    while IFS=$'\t' read -r field old_value new_value; do
      case "$field" in
        schedulerType)
          log_warn "Scheduler changed: ${old_value} -> ${new_value}"
          automatic_clean_build_dirs=true
          ;;
        oracleSupport)
          log_warn "Oracle support changed: ${old_value} -> ${new_value}"
          automatic_clean_build_dirs=true
          ;;
        buildGenerator)
          log_warn "Build generator changed: ${old_value} -> ${new_value}"
          automatic_clean_build_dirs=true
          ;;
        platform)
          log_warn "Build platform changed: ${old_value} -> ${new_value}"
          automatic_clean_build_dirs=true
          ;;
        cmakeBuildType) log_warn "CMake build type changed: ${old_value} -> ${new_value}" ;;
        enableSccache) log_warn "Sccache setting changed: ${old_value} -> ${new_value}" ;;
        buildTestPackages) log_warn "Test package setting changed: ${old_value} -> ${new_value}" ;;
        buildDebugPackages) log_warn "Debug package setting changed: ${old_value} -> ${new_value}" ;;
        runUnitTests) log_warn "Unit test setting changed: ${old_value} -> ${new_value}" ;;
        sanitizers) log_warn "Sanitizer mode changed: ${old_value} -> ${new_value}" ;;
        ctaVersion) log_warn "CTA version changed: ${old_value} -> ${new_value}" ;;
        ctaProtoVersion) log_warn "cta-proto version changed: ${old_value} -> ${new_value}" ;;
        projectFingerprint) log_warn "Project metadata changed; refreshing source packages and dependencies." ;;
        jobs) log_warn "CMake job count changed: ${old_value} -> ${new_value}" ;;
      esac
    done < <(jq -r --argjson desired "$build_configuration_json" '
      ["schedulerType", "oracleSupport", "buildGenerator", "platform", "cmakeBuildType",
       "enableSccache", "buildTestPackages", "buildDebugPackages", "runUnitTests", "sanitizers",
       "ctaVersion", "ctaProtoVersion", "jobs", "projectFingerprint"][] as $field
      | select(.[$field] != $desired[$field])
      | [$field, (.[$field] | tostring), ($desired[$field] | tostring)]
      | @tsv' <<<"$previous_configuration_json")

    if [[ ! -d "${project_root}/build/${platform}" ]]; then
      log_warn "The recorded package build directory is missing."
      automatic_clean_build_dirs=true
    fi
  else
    if [[ $build_output_exists == true ]]; then
      if [[ -f "$build_state_file" ]]; then
        log_warn "Build state change detected."
      else
        log_warn "Existing build output has no recorded build state at ${build_state_file}."
      fi
      automatic_clean_build_dirs=true
    fi
  fi

  if [[ $automatic_clean_build_dirs == true ]]; then
    log_warn "Automatically cleaning build/${platform}/."
    clean_build_dirs=true
  fi

  # Regenerate source packages and refresh dependencies together when build inputs or output change.
  if [[ $state_matches_configuration == false || $clean_build_dirs == true ]]; then
    rebuild_source_packages=true
    reinstall_source_packages=true
  fi

  # Replace only this worktree's container when requested.
  if [[ $reset == true || $refresh_build_container == true ]]; then
    if container_exists "$build_container_name"; then
      log_task "Removing build container ${build_container_name}..."
      remove_container "$build_container_name" \
        || die "Failed to remove build container '${build_container_name}'."
    fi
    if container_exists "$build_container_name"; then
      die "Failed to remove build container '${build_container_name}'. Refusing to rebuild while the name is still in use."
    fi
  fi

  # Reuse the exact project-specific container, including a stopped one.
  if container_exists "$build_container_name"; then
    local current_container_status
    current_container_status=$(container_status "$build_container_name") \
      || die "Failed to inspect existing build container '${build_container_name}'."
    case "$current_container_status" in
      running)
        warn_build_dockerfile_changed "$build_container_name" "$dockerfile_fingerprint"
        log_task "Reusing running build container: ${build_container_name}"
        ;;
      created|exited|stopped)
        warn_build_dockerfile_changed "$build_container_name" "$dockerfile_fingerprint"
        log_task "Starting existing stopped build container ${build_container_name}..."
        podman start "$build_container_name" >/dev/null \
          || die "Failed to start existing build container '${build_container_name}'."
        ;;
      *)
        log_warn "Build container is ${current_container_status}; force-removing it before recreation."
        remove_container "$build_container_name" \
          || die "Failed to remove build container '${build_container_name}' in state '${current_container_status}'."
        ;;
    esac
  fi

  if ! container_exists "$build_container_name"; then
    print_header "SETTING UP BUILD CONTAINER"
    build_container_restarted=true
    log_task "Building the build container image..."
    local previous_image_id
    previous_image_id=$(podman image inspect --format '{{.Id}}' "$build_image_name" 2>/dev/null || true)
    "${build_command[@]}" --no-cache -t "${build_image_name}" -f "${build_dockerfile}" .
    log_task "Starting build container ${build_container_name}..."
    local run_output
    if ! run_output=$(podman run -dit --rm --name "${build_container_name}" \
      --label "ch.cern.cta.build-dockerfile-sha256=${dockerfile_fingerprint}" \
      -v "${project_root}:${mount_basedir}:z" \
      "${build_image_name}" \
      /bin/bash 2>&1); then
      if [[ $run_output =~ [Nn]ame.*already.*in.*use || $run_output =~ name.*is.*in.*use ]]; then
        die "Podman reported that '${build_container_name}' does not exist, but its name is still reserved. Inspect it with 'podman container inspect ${build_container_name}' and remove the stale container or storage record before retrying. Runtime error: ${run_output}"
      fi
      die "Failed to create build container '${build_container_name}': ${run_output}"
    fi

    # Other worktrees can still use the previous builder. Never force its removal.
    if [[ -n "$previous_image_id" ]] &&
       podman images -q --filter "id=$previous_image_id" --filter dangling=true | grep -q .; then
      podman image rm "$previous_image_id" >/dev/null \
        || log_warn "Could not remove superseded image $previous_image_id."
    fi
  fi

  print_header "BUILDING PACKAGES"

  local package_command=binary
  local build_package_flags=()
  local install_source_packages=false

  [[ $rebuild_source_packages == true ]] && package_command=all

  if [[ $build_container_restarted == true || $reinstall_source_packages == true || $force_install == true ]]; then
    [[ $internal_repos_forced_public == false ]] && enable_internal_repos=true
    detect_internal_repos
    if [[ -n $previous_internal_repos && $previous_internal_repos != "$enable_internal_repos" ]]; then
      log_warn "Repository mode changed: internal repositories ${previous_internal_repos} -> ${enable_internal_repos}"
    fi
    build_configuration_json=$(jq -c --argjson internalRepos "$enable_internal_repos" \
      '.internalRepos = $internalRepos' <<<"$build_configuration_json")
    [[ $reinstall_source_packages == true ]] && log_task "Refreshing build dependencies from the regenerated source packages..."
    install_source_packages=true
  fi

  if [[ $package_command == binary && $install_source_packages == true ]]; then
    local source_package_directory
    source_package_directory=$(package_directory source)
    build_package_flags+=(
      --install-source-packages
      --source-package-dir "${mount_basedir}/build/${platform}/${source_package_directory}"
    )
  fi

  # Let the package builder clean both build output and generated packaging state inside the container.
  [[ $clean_build_dirs == true ]] && build_package_flags+=(--clean-build-dir)
  [[ $enable_debug_image == false ]] && build_package_flags+=(--skip-test-packages)
  [[ $skip_unit_tests == true ]] && build_package_flags+=(--skip-unit-tests)
  [[ $skip_debug_packages == true ]] && build_package_flags+=(--skip-debug-packages)
  [[ $enable_sccache == true ]] && build_package_flags+=(--enable-sccache)
  [[ $enable_internal_repos == true ]] && build_package_flags+=(--enable-internal-repos)
  build_package_flags+=(--sanitizers "$sanitizers")
  [[ $extra_telemetry == true ]] && build_package_flags+=(--extra-telemetry)
  # Refresh older outer caches once to select packaging without compiling CTA.
  if [[ $state_matches_configuration == true \
      && $previous_build_successful == true \
      && $rebuild_source_packages == false \
      && $build_container_restarted == false \
      && -f "${project_root}/build/${platform}/CMakeCache.txt" \
      && $clean_build_dirs == false ]] \
      && grep -qx 'CTA_BUILD_MODE:STRING=binary-package' "${project_root}/build/${platform}/CMakeCache.txt"; then
    build_package_flags+=(--skip-cmake)
  fi

  write_build_state "$build_configuration_json" false

  # Resolve native package metadata before invoking the container build.
  local package_version
  package_version=$(python3 "${project_root}/scripts/build/cta_version.py" native "$cta_version" "$platform" "$scheduler_type" "$catalogue_type")

  bash "${project_root}/scripts/build/build_python.sh" --cta-version "$cta_version"

  # Forward terminal input, including Ctrl-C, while preserving Ninja's progress display.
  podman exec --interactive --tty "${build_container_name}" \
    .${mount_basedir}/scripts/build/build_packages.sh "${package_command}" \
    --build-dir "${mount_basedir}/build" \
    --build-generator "${build_generator}" \
    --create-build-dir \
    --cta-version "${package_version}" \
    --cta-proto-version "${cta_proto_version}" \
    --scheduler-type "${scheduler_type}" \
    --oracle-support "${oracle_support}" \
    --cmake-build-type "${cmake_build_type}" \
    --jobs "${num_jobs}" \
    "${build_package_flags[@]}"

  write_build_state "$build_configuration_json" true

}

# Import the complete local CTA image batch into each available local Kubernetes runtime.
load_cta_images_into_kubernetes() {
  [[ $cta_image_registry == "$local_image_registry" ]] || return 0

  local targets=(cta-taped cta-maintd cta-rmcd cta-admin-api cta-workflow-api cta-tools)
  [[ $enable_debug_image == true ]] && targets+=(cta-debug)

  local runtime target
  local loaded=false
  local image_refs=()
  for target in "${targets[@]}"; do
    image_refs+=("${local_image_registry}/cta/ctageneric/${target}:${cta_image_tag}")
  done

  for runtime in minikube k3s; do
    command -v "$runtime" >/dev/null 2>&1 || continue

    # Batch images so shared layers occur only once in the archive.
    log_task "Loading ${#image_refs[@]} container images into ${runtime}..."
    case "$runtime" in
      minikube)
        podman save --multi-image-archive "${image_refs[@]}" | minikube image load --overwrite - || return $?
        ;;
      k3s)
        podman save --multi-image-archive "${image_refs[@]}" | sudo /usr/local/bin/k3s ctr images import --local - || return $?
        ;;
    esac
    loaded=true
  done

  if [[ $loaded == false ]]; then
    log_task "No local Kubernetes runtime is available. Images remain available in Podman."
  fi
}

# Build CTA service images from local packages and load them into available local Kubernetes runtimes.
images_cta() {
  # Constants
  local -r binary_package_directory=$(package_directory binary)
  local -r image_dockerfile="docker/cta/${platform}/prod.Dockerfile"
  local -r package_source="build/${platform}/${binary_package_directory}" # relative to project root
  local -r python_source="build/python"

  print_header "BUILDING CONTAINER IMAGES"
  detect_internal_repos

  # Build
  log_task "Building container images tagged ${cta_image_tag} from ${package_source}..."
  local extra_image_build_options=()
  [[ $enable_internal_repos == true ]] && extra_image_build_options+=(--enable-internal-repos)
  [[ $oracle_support == true ]] && extra_image_build_options+=(--enable-oracle-support)
  [[ $enable_debug_image == true ]] && extra_image_build_options+=(--enable-debug-image)
  cd "${project_root}"
  ./scripts/build/build_images.sh \
    --tag "${cta_image_tag}" \
    --package-src "${package_source}" \
    --python-src "${python_source}" \
    --dockerfile "${image_dockerfile}" \
    "${extra_image_build_options[@]}" || return $?

  load_cta_images_into_kubernetes
}

# Check deployment prerequisites and namespace ownership.
validate_deployment_environment() {
  local_kubernetes_available \
    || die "Cannot deploy CTA: neither minikube nor k3s is installed, so local images are unavailable."
  command -v kubectl >/dev/null 2>&1 || die "kubectl is required to deploy CTA."
  ensure_namespace_owned
}

# Delete the CTA instance while preserving its persistent volumes.
delete_cta_namespace() {
  cd "${project_root}/ci/orchestration"
  ./delete_instance.sh -n "${namespace}" --keep-pvs
}

# Wait for background namespace deletion and remove its temporary log.
cleanup_background_namespace_deletion() {
  if [[ -n $namespace_deletion_pid ]]; then
    wait "$namespace_deletion_pid" >/dev/null 2>&1 || true
  fi
  if [[ -n $namespace_deletion_log ]]; then
    rm -f -- "$namespace_deletion_log"
  fi
}

# Start deleting the previous deployment in the background while the build runs.
start_namespace_deletion() {
  validate_deployment_environment

  namespace_deletion_log=$(mktemp --tmpdir "cta-dev-namespace-deletion-XXXXXX.log")
  delete_cta_namespace >"$namespace_deletion_log" 2>&1 &
  namespace_deletion_pid=$!
  trap cleanup_background_namespace_deletion EXIT

  log_task "Deleting the previous CTA deployment in the background while building..."
}

# Complete namespace deletion and report any background deletion failure.
finish_namespace_deletion() {
  print_header "DELETING OLD CTA DEPLOYMENTS"

  if [[ -z $namespace_deletion_pid ]]; then
    delete_cta_namespace
    return
  fi

  local deletion_status=0
  wait "$namespace_deletion_pid" || deletion_status=$?
  namespace_deletion_pid=""
  cat "$namespace_deletion_log"
  rm -f -- "$namespace_deletion_log"
  namespace_deletion_log=""

  [[ $deletion_status -eq 0 ]] || die "Failed to delete the previous CTA deployment."
}

# Recreate the CTA development instance using images already available to the cluster.
deploy_cta() {
  validate_deployment_environment

  [[ -n $eos_image_repository ]] && extra_deployment_options+=(--eos-image-repository "$eos_image_repository")
  [[ -n $eos_image_tag ]] && extra_deployment_options+=(--eos-image-tag "$eos_image_tag")
  [[ -n $dcache_image_repository ]] && extra_deployment_options+=(--dcache-image-repository "$dcache_image_repository")
  [[ -n $dcache_image_tag ]] && extra_deployment_options+=(--dcache-image-tag "$dcache_image_tag")
  extra_deployment_options+=("${eos_values[@]}" "${dcache_values[@]}")
  [[ $local_telemetry == true ]] && extra_deployment_options+=(--local-telemetry)
  # Match the build-selected scheduler; explicit consumer overlays follow this default.
  if [[ $scheduler_type == pgsched ]]; then
    extra_deployment_options+=(--cta-values presets/cta/scheduler/postgres.yaml)
  fi
  # Select defaults for the build backend before applying user overlays.
  local infra_defaults=()
  if [[ $no_default_infra == false ]]; then
    [[ -n $catalogue_secret ]] || infra_defaults+=(--infra-values presets/infra/catalogue-postgres.yaml)
    if [[ -z $scheduler_secret ]]; then
      if [[ $scheduler_type == pgsched ]]; then
        infra_defaults+=(--infra-values presets/infra/scheduler-postgres.yaml)
      else
        infra_defaults+=(--infra-values presets/infra/scheduler-vfs.yaml)
      fi
    fi
  fi
  # Defaults are already selected here; prevent create_instance from adding its VFS defaults.
  extra_deployment_options+=(--no-default-infra "${infra_defaults[@]}" "${infra_config[@]}" "${cta_overrides[@]}")
  [[ -z $catalogue_secret ]] || extra_deployment_options+=(--catalogue-secret "$catalogue_secret")
  [[ -z $scheduler_secret ]] || extra_deployment_options+=(--scheduler-secret "$scheduler_secret")
  # Connections without a Secret flag reset by default; Secret-selected connections require an explicit request.
  if [[ -z $catalogue_secret || $reset_catalogue == true ]]; then
    extra_deployment_options+=(--reset-catalogue)
  fi
  if [[ -z $scheduler_secret || $reset_scheduler == true ]]; then
    extra_deployment_options+=(--reset-scheduler)
  fi
  # Translate the exclusive selection into the orchestration script's independent switches.
  local eos_enabled=false dcache_enabled=false
  case "$disk_system" in
    eos) eos_enabled=true ;;
    dcache) dcache_enabled=true ;;
  esac
  local deployment_args=( --namespace "${namespace}" \
    --cta-image-registry "${cta_image_registry}" \
    --cta-image-tag "${cta_image_tag}" \
    --eos-enabled "${eos_enabled}" \
    --dcache-enabled "${dcache_enabled}" \
    "${extra_deployment_options[@]}")

  finish_namespace_deletion

  print_header "DEPLOYING CTA"
  log_task "Deploying CTA images ${cta_image_registry}/cta/ctageneric/*:${cta_image_tag}"
  cd "${project_root}/ci/orchestration"
  ./create_instance.sh "${deployment_args[@]}"

  if [[ $local_telemetry == true ]]; then
    # Prometheus is exposed through a local port-forward, not a public endpoint.
    echo
    echo "Local telemetry dashboard (Prometheus): http://localhost:9090/query"
    echo "Start port forwarding in another terminal:"
    echo "  kubectl --namespace ${namespace} port-forward svc/ci-prometheus-server 9090:80"
    echo "If running on a remote development machine, also run on your workstation:"
    echo "  ssh -N -L 9090:localhost:9090 <user>@<dev-machine>"
  fi
}

# Select and run a system test in the installed Python environment.
test_cta() {
  [[ -x "$venv_dir/bin/python" && -x "$venv_dir/bin/pytest" ]] || \
    die "CTA development environment is missing. Run '$(basename "$0") install' first."
  print_header "RUNNING TESTS"

  source "$venv_dir/bin/activate" || (log_error "Failed to activate the Python virtual environment. Run \"$(basename "$0") install\" to create it." && exit 1)

  if [[ -z "${selected_test}" ]]; then
    PS3="Select test: "
    select selected_test in "${available_tests[@]}"; do
      [[ -n "${selected_test}" ]] && break
      log_error "Invalid selection."
    done
  fi

  cd "${project_root}/ci/system_tests"

  log_task "Running system test ${selected_test}..."
  local test_path
  local lifecycle_options=()
  case "${selected_test}" in
    setup|verification|teardown)
      test_path="tests/${selected_test}/"
      ;;
    *)
      test_path="tests/${selected_test}_test.py"
      lifecycle_options=(--setup --verification --teardown)
      ;;
  esac

  pytest \
    "${test_path}" \
    --namespace "${namespace}" \
    "${lifecycle_options[@]}" \
    "${pytest_args[@]}"

  deactivate
}

# Run a workflow stage and record its elapsed time.
run_timed_stage() {
  local -r stage_name="$1"
  local -r stage_function="$2"
  local -r start_time=$SECONDS

  "$stage_function"

  stage_names+=("$stage_name")
  stage_durations+=("$((SECONDS - start_time))")
}

# Print recorded stage durations and their total.
print_stage_summary() {
  echo
  echo "$program_name stage durations:"

  local i total_duration=0
  for i in "${!stage_names[@]}"; do
    printf "  %-7s %d seconds\n" "${stage_names[$i]}:" "${stage_durations[$i]}"
    total_duration=$((total_duration + stage_durations[i]))
  done
  printf "  %-7s %d seconds\n" "Total:" "$total_duration"
}

# Build packages and images, then deploy CTA and report stage timings.
up_cta() {
  start_namespace_deletion
  run_timed_stage "Build" build_cta
  run_timed_stage "Images" images_cta
  run_timed_stage "Deploy" deploy_cta
  print_stage_summary
}

# Build and deploy CTA with debug symbols and print debugger attachment instructions.
debug_cta() {
  skip_debug_packages=false
  enable_debug_image=true

  run_timed_stage "Build" build_cta
  run_timed_stage "Images" images_cta
  run_timed_stage "Deploy" deploy_cta
  print_stage_summary

  local -r debug_image="${cta_image_registry}/cta/ctageneric/cta-debug:${cta_image_tag}"

  # In the future we may want to improve this by suggesting specific containers
  cat <<EOF

CTA debug environment is ready.

List the deployed pods:
  kubectl -n ${namespace} get pods

Choose a pod and one of its application containers, then attach the debugger:
  export POD=<pod>
  export CONTAINER=<container>
  kubectl -n ${namespace} debug pod/\${POD} -it \\
    --target=\${CONTAINER} \\
    --container=cta-debugger \\
    --image=${debug_image} \\
    --profile=general \\
    --custom=${debug_profile_file} \\
    -- bash

Core dumps are available inside the debug container under /var/log/tmp.
Example: gdb /usr/bin/<executable> /var/log/tmp/<core-file>
EOF
}

# Build, deploy, and run system tests, then report stage timings.
all_cta() {
  start_namespace_deletion
  run_timed_stage "Build" build_cta
  run_timed_stage "Images" images_cta
  run_timed_stage "Deploy" deploy_cta
  test_cta
  print_stage_summary
}

# Install the command, Bash completion, development environment, and Git hooks.
install_cta_dev() {
  local -r bin_dir="$HOME/.local/bin"
  local -r link_path="$bin_dir/$program_name"
  local -r script_path="$(realpath "$0")"
  local -r completion_src="${project_root}/ci/${program_name}.bash-completion"
  local -r completion_dir="$HOME/.local/share/bash-completion/completions"
  local -r completion_dst="${completion_dir}/${program_name}"

  echo "This will:"
  echo "  - Install the $program_name command symlink to $link_path"
  echo "  - Install Bash completion to $completion_dst"
  echo "  - Create a Python virtual environment in $venv_dir"
  echo "  - Install the Python workspace with development dependencies"
  echo "  - Install the pre-commit Git hook"
  read -r -p "Continue? [y/N] " confirm
  [[ "$confirm" =~ ^[Yy]$ ]] || return 1

  log_task "Installing the ${program_name} command..."
  mkdir -p "$bin_dir"
  ln -sf "$script_path" "$link_path"

  mkdir -p "$completion_dir"
  install -m 644 "$completion_src" "$completion_dst"

  log_task "Preparing the Python development environment..."
  UV_PROJECT_ENVIRONMENT="$venv_dir" uv sync --project "$project_root" \
    --locked --all-packages --all-extras --group dev

  log_task "Installing the pre-commit Git hook..."
  UV_PROJECT_ENVIRONMENT="$venv_dir" uv run --directory "$project_root" --no-sync pre-commit install

  log_task "Setting up git merge driver for .secrets.baseline"
  git -C "$project_root" config merge.detect-secrets.name "Merge driver for detect-secrets baseline"
  git -C "$project_root" config merge.detect-secrets.driver "$project_root/scripts/git/git-merge-detect-secrets.sh %O %A %B"

  log_success "Installed ${program_name}."
  if [[ ! -r /usr/share/bash-completion/bash_completion \
    && ! -r /etc/bash_completion \
    && ! -r /usr/local/etc/profile.d/bash_completion.sh \
    && ! -r /opt/homebrew/etc/profile.d/bash_completion.sh ]]; then
    log_warn "Bash completion does not appear to be available. Install the bash-completion package to enable ${program_name} completion."
  fi
  log_warn "Restart your shell to use ${program_name} and its Bash completion."
}

# =========================================================================
#  Main
# =========================================================================

# Load configuration, validate arguments and prerequisites, and dispatch the requested command.
main() {
  if [[ $# -eq 0 ]]; then
    usage
    exit 1
  fi

  local -r command="$1"
  shift

  if [[ "$command" == "help" || "$command" == "-h" || "$command" == "--help" ]]; then
    usage
    exit 0
  fi

  load_cta_dev_env
  parse_options "$command" "$@"

  [[ $show_help == true ]] || command -v uv >/dev/null 2>&1 \
    || die "uv is required. Install uv and retry."

  case "$command" in
    build|images|up|debug|all)
      validate_podman
      ;;
    deploy)
      [[ $cta_image_registry != "$local_image_registry" ]] || validate_podman
      ;;
  esac

  case "$command" in
    build)
      [[ $show_help == true ]] && usage_build
      build_cta
      ;;
    images)
      [[ $show_help == true ]] && usage_images
      images_cta
      ;;
    deploy)
      [[ $show_help == true ]] && usage_deploy
      deploy_cta
      ;;
    test)
      [[ $show_help == true ]] && usage_test
      test_cta
      ;;
    up)
      [[ $show_help == true ]] && usage
      up_cta
      ;;
    debug)
      [[ $show_help == true ]] && usage_debug
      debug_cta
      ;;
    all)
      [[ $show_help == true ]] && usage
      all_cta
      ;;
    install)
      [[ $show_help == true ]] && usage
      install_cta_dev
      ;;
    *)
      unsupported_argument "Unknown command: $command"
      ;;
  esac
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
