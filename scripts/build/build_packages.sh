#!/bin/bash

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -e

source "$(dirname "${BASH_SOURCE[0]}")/../lib/log_utils.sh"
source "$(dirname "${BASH_SOURCE[0]}")/../lib/transfer_status.sh"

# Match CI runtime behaviour for tests executed during packaging; allow explicit overrides.
export UBSAN_OPTIONS="${UBSAN_OPTIONS:-print_stacktrace=1}"

usage() {
  echo
  echo "Usage: $0 <source|binary|all|deps> [options]"
  echo
  echo "Builds CTA source packages, binary packages, or both in one build directory."
  echo "deps builds the source packages and installs their build dependencies, without building binaries."
  echo
  echo "Required options:"
  echo "  --build-dir <directory>                 Build root. The detected platform is appended to it."
  echo "  --build-generator <generator>           CMake generator, normally Ninja or Unix Makefiles."
  echo "  --scheduler-type <type>                 Scheduler type: objectstore or pgsched."
  echo "  --cta-version <version>                 CTA version, e.g. 6~dev1.gabcdef12-1 or 6.1.0-1.pgall.el9."
  echo "  --cmake-build-type <type>               Release, Debug, RelWithDebInfo, or MinSizeRel."
  echo
  echo "Required for binary and all:"
  echo "  --cta-proto-version <version>           cta-proto version."
  echo
  echo "General options:"
  echo "  -j, --jobs <number>                     Number of parallel build jobs."
  echo "      --clean-build-dir                   Remove the build directory before configuring."
  echo "      --create-build-dir                  Create the build directory if it does not exist."
  echo "      --oracle-support <ON|OFF>           Oracle support; default: ON for RPM, OFF for Debian."
  echo "      --extra-telemetry                   Enable performance telemetry instrumentation."
  echo "      --enable-internal-repos             Enable internal package repositories when installing dependencies."
  echo
  echo "Binary package options:"
  echo "      --source-package-dir <directory>    Source packages used to install build dependencies."
  echo "      --install-source-packages           Install dependencies from --source-package-dir."
  echo "      --skip-dependency-install           With all, do not install source-package dependencies."
  echo "      --enable-sccache                    Enable sccache."
  echo "      --sanitizers <mode>                 none, address, undefined, address,undefined, or thread."
  echo "      --skip-debug-packages               Do not build native debug packages."
  echo "      --skip-test-packages                Compile tests but do not package them."
  echo "      --skip-unit-tests                   Do not run unit tests while building packages."
  echo "      --skip-cmake                        Skip configuration for a standalone binary build."
  echo "      --sbom-path <path>                  Generate the Rust CycloneDX BOM and copy it to this path."
  echo
  echo "The host platform and native package format are detected automatically."
  echo "Supports enterprise Linux RPMs and Debian 13 amd64 packages."
  echo
}

project_root="$(realpath "$(dirname "${BASH_SOURCE[0]}")/../..")"

command="${1:-}"
if [[ -z "$command" || "$command" == "-h" || "$command" == "--help" ]]; then
  usage
  [[ -n "$command" ]] && exit 0
  exit 1
fi
shift

case "$command" in
  source | binary | all | deps) ;;
  *) die_usage "Unknown package command: $command" ;;
esac

build_root=""
build_generator=""
cta_version=""
scheduler_type=""
cmake_build_type=""
cta_proto_version=""
source_package_dir=""

num_jobs=$(nproc --ignore=2)
clean_build_dir=false
create_build_dir=false
oracle_support=true
oracle_support_explicit=false
extra_telemetry=false
install_source_packages=false
skip_dependency_install=false
use_internal_repos=false
enable_sccache=false
sanitizers="none"
skip_test_packages=false
skip_debug_packages=false
skip_unit_tests=false
skip_cmake=false
sbom_path=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --build-dir | --build-generator | --scheduler-type | --cta-version | \
      --cmake-build-type | --cta-proto-version | --source-package-dir | -j | --jobs | --oracle-support |\
      --sanitizers | --sbom-path)
      [[ $# -gt 1 ]] || error_usage "$1 requires an argument"
      option="$1"
      value="$2"
      shift 2

      case "$option" in
        --build-dir) build_root=$(realpath -m "$value") ;;
        --build-generator) build_generator="$value" ;;
        --scheduler-type) scheduler_type="$value" ;;
        --cta-version) cta_version="$value" ;;
        --cmake-build-type) cmake_build_type="$value" ;;
        --cta-proto-version) cta_proto_version="$value" ;;
        --source-package-dir) source_package_dir=$(realpath -m "$value") ;;
        -j | --jobs) num_jobs="$value" ;;
        --oracle-support)
          oracle_support_explicit=true
          case "${value,,}" in
            on | true) oracle_support=true ;;
            off | false) oracle_support=false ;;
            *) die_usage "--oracle-support must be ON or OFF" ;;
          esac
          ;;
        --sanitizers) sanitizers="$value" ;;
        --sbom-path) sbom_path=$(realpath -m "$value") ;;
      esac
      ;;
    --clean-build-dir) clean_build_dir=true; shift ;;
    --create-build-dir) create_build_dir=true; shift ;;
    --extra-telemetry) extra_telemetry=true; shift ;;
    --install-source-packages) install_source_packages=true; shift ;;
    --skip-dependency-install) skip_dependency_install=true; shift ;;
    --enable-internal-repos) use_internal_repos=true; shift ;;
    --enable-sccache) enable_sccache=true; shift ;;
    --skip-test-packages) skip_test_packages=true; shift ;;
    --skip-debug-packages) skip_debug_packages=true; shift ;;
    --skip-unit-tests) skip_unit_tests=true; shift ;;
    --skip-cmake) skip_cmake=true; shift ;;
    -h | --help) usage; exit 0 ;;
    *) die_usage "Invalid argument: $1" ;;
  esac
done

case "$sanitizers" in
  none|address|undefined|address,undefined|thread) ;;
  *) die_usage "--sanitizers must be none, address, undefined, address,undefined, or thread" ;;
esac

[[ -n "$build_root" ]] || die_usage "Missing mandatory argument --build-dir"
[[ -n "$build_generator" ]] || die_usage "Missing mandatory argument --build-generator"
[[ -n "$scheduler_type" ]] || die_usage "Missing mandatory argument --scheduler-type"
[[ -n "$cta_version" ]] || die_usage "Missing mandatory argument --cta-version"
[[ -n "$cmake_build_type" ]] || die_usage "Missing mandatory argument --cmake-build-type"
[[ "$build_root" != "/" && "$build_root" != "$project_root" ]] \
  || die_usage "--build-dir must not be the filesystem or project root"

[[ "$scheduler_type" == "objectstore" || "$scheduler_type" == "pgsched" ]] \
  || die_usage "--scheduler-type must be objectstore or pgsched"
[[ "$cmake_build_type" =~ ^(Release|Debug|RelWithDebInfo|MinSizeRel)$ ]] \
  || die_usage "--cmake-build-type must be Release, Debug, RelWithDebInfo, or MinSizeRel"
[[ "$num_jobs" =~ ^[1-9][0-9]*$ ]] || die_usage "--jobs must be a positive integer"

if [[ "$build_generator" != "Ninja" && "$build_generator" != "Unix Makefiles" ]]; then
  log_warn "Build generator $build_generator is not officially supported. Compilation might not succeed."
fi

if [[ "$command" != "source" && "$command" != "deps" && -z "$cta_proto_version" ]]; then
  die_usage "Missing mandatory argument --cta-proto-version"
fi
if [[ ( "$command" == "source" || "$command" == "deps" ) && "$skip_cmake" == true ]]; then
  die_usage "--skip-cmake is only valid with binary"
fi
if [[ "$command" == "all" && "$skip_cmake" == true ]]; then
  die_usage "--skip-cmake cannot be used with all"
fi
if [[ ( "$command" == "source" || "$command" == "deps" ) && "$install_source_packages" == true ]]; then
  die_usage "--install-source-packages is only valid with binary"
fi
if [[ "$command" == "binary" && "$install_source_packages" == true && -z "$source_package_dir" ]]; then
  die_usage "--install-source-packages requires --source-package-dir"
fi
if [[ "$command" != "all" && "$skip_dependency_install" == true ]]; then
  die_usage "--skip-dependency-install is only valid with all"
fi

detect_package_backend() {
  local os_id=""
  local os_version_id=""

  [[ -r /etc/os-release ]] || die "Cannot detect the host platform: /etc/os-release is unavailable."
  # os-release is a system-provided shell-compatible data file.
  source /etc/os-release
  os_id="${ID:-}"
  os_version_id="${VERSION_ID:-}"

  case "$os_id" in
    centos | rhel | almalinux | rocky)
      package_format="rpm"
      platform="el${os_version_id%%.*}"
      ;;
    debian)
      package_format="deb"
      platform="debian${os_version_id%%.*}"
      [[ "$oracle_support_explicit" == true ]] || oracle_support=false
      [[ "$scheduler_type" == pgsched && "$oracle_support" == false ]] \
        || die "Debian requires --scheduler-type pgsched and Oracle support disabled."
      if [[ "$use_internal_repos" == true ]]; then
        log_warn "Internal repositories are not configured for Debian; ignoring --enable-internal-repos."
        use_internal_repos=false
      fi
      # Accept the shared option, but do not invoke unsupported SBOM tooling.
      if [[ -n "$sbom_path" ]]; then
        log_warn "SBOM generation is not implemented for Debian; ignoring --sbom-path."
        sbom_path=""
      fi
      ;;
    *)
      die "Unsupported host platform ${os_id:-unknown} ${os_version_id:-unknown}. No package backend is implemented for it."
      ;;
  esac

  [[ -d "$project_root/docker/cta/$platform" ]] \
    || die "Detected platform $platform is not supported by this checkout."
}

prepare_build_directory() {
  if [[ "$clean_build_dir" == true ]]; then
    log_task "Removing old build directory ${build_dir}..."
    rm -rf -- "$build_dir"
    if [[ $platform == debian13 && -f "${project_root}/debian/.cta-generated" && ! -L "${project_root}/debian" ]]; then
      rm -rf -- "${project_root}/debian"
    fi
  fi

  if [[ "$create_build_dir" == true ]]; then
    mkdir -p "$build_dir"
  elif [[ ! -d "$build_dir" ]]; then
    die "Build directory $build_dir does not exist. Create it or use --create-build-dir."
  fi
}

cmake_bool() {
  [[ "$1" == true ]] && echo ON || echo OFF
}

configure_build() {
  local package_mode="$1"
  local build_test_packages=true
  [[ "$skip_test_packages" == true ]] && build_test_packages=false
  local build_debug_packages=true
  local run_unit_tests=true
  [[ "$skip_debug_packages" == true ]] && build_debug_packages=false
  [[ "$skip_unit_tests" == true ]] && run_unit_tests=false

  local cmake_options=(
    -D "CTA_BUILD_MODE:STRING=${package_mode}-package"
    -D "CTA_SANITIZERS:STRING=${sanitizers}"
    -D "CTA_BUILD_TEST_PACKAGES:BOOL=$(cmake_bool "$build_test_packages")"
    -D "CTA_BUILD_DEBUG_PACKAGES:BOOL=$(cmake_bool "$build_debug_packages")"
    -D "CTA_RUN_UNIT_TESTS:BOOL=$(cmake_bool "$run_unit_tests")"
    -D "CTA_VERSION:STRING=${cta_version}"
    -D "CMAKE_BUILD_TYPE=${cmake_build_type}"
    -D "CTA_WITH_ORACLE:BOOL=$(cmake_bool "$oracle_support")"
    -D "CTA_USE_EXTRA_TELEMETRY:BOOL=$(cmake_bool "$extra_telemetry")"
    -D "CTA_USE_PGSCHED:BOOL=$([[ "$scheduler_type" == pgsched ]] && echo ON || echo OFF)"
    -D "JOBS_COUNT:INT=${num_jobs}"
  )
  if [[ -n "$cta_proto_version" ]]; then
    cmake_options+=(-D "CTA_PROTO_VERSION:STRING=${cta_proto_version}")
  fi

  if [[ "$package_mode" == "binary" ]]; then
    cmake_options+=(
      -D "CTA_SHOW_CONFIGURATION_SUMMARY:BOOL=OFF"
      -D "ENABLE_SCCACHE:BOOL=$(cmake_bool "$enable_sccache")"
    )
  fi

  export GTEST_COLOR=yes

  log_task "Configuring ${package_mode} package build..."
  (
    set -x
    cmake "${cmake_options[@]}" -G "$build_generator" -S "$project_root" -B "$build_dir"
  )
}

build_target() {
  local target="$1"
  log_task "Building ${target} with ${build_generator}..."
  cmake --build "$build_dir" --target "$target" --parallel "$num_jobs"
}

source_package_target() {
  case "$package_format" in
    rpm) echo cta_srpm ;;
    deb) echo cta_dsc ;;
    *) die "No source-package target is implemented for package format $package_format." ;;
  esac
}

binary_package_target() {
  case "$package_format" in
    rpm) echo cta_rpm ;;
    deb) echo cta_deb ;;
    *) die "No binary-package target is implemented for package format $package_format." ;;
  esac
}

generated_source_package_dir() {
  case "$package_format" in
    rpm) echo "$build_dir/RPM/SRPMS" ;;
    deb) echo "$build_dir/DEB" ;;
    *) die "No source-package output directory is implemented for package format $package_format." ;;
  esac
}

build_source_packages() {
  build_target "$(source_package_target)"
}

build_binary_packages() {
  # Clear binary packages from earlier versions, preserving source-package inputs.
  case "$package_format" in
    rpm)
      local rpm_output_dir="${build_dir:?Missing build directory}/RPM/RPMS"
      log_task "Cleaning binary package output ${rpm_output_dir}..."
      rm -rf -- "$rpm_output_dir"
      mkdir -p -- "$rpm_output_dir"
      ;;
    deb)
      rm -f -- "$build_dir/DEB/"*.deb "$build_dir/DEB/"*.ddeb \
        "$build_dir/DEB/"*_amd64.changes "$build_dir/DEB/"*_amd64.buildinfo
      ;;
    *) die "No binary-package cleanup is implemented for package format $package_format." ;;
  esac

  build_target "$(binary_package_target)"
}

build_rust_sbom() {
  local dest_dir="$1"

  if [[ ! -e "$dest_dir" ]]; then
    mkdir -p "$dest_dir"
  fi

  log_task "Building Rust CycloneDX BOMs..."
  cargo cyclonedx --format json

  cp lib/rust/*/*.cdx.json tools/*/*.cdx.json "$dest_dir"/
  log_success "Rust BOMs copied to ${dest_dir}"
}

install_rpm_build_dependencies() {
  local srpm_dir="$1"

  [[ -d "$srpm_dir" ]] || die "Source package directory $srpm_dir does not exist."
  compgen -G "$srpm_dir/*.src.rpm" >/dev/null \
    || compgen -G "$srpm_dir/*.rpm" >/dev/null \
    || die "No source RPMs found in $srpm_dir."

  "$project_root/scripts/project-json/generate_versionlock.py" --platform "$platform" >/etc/yum/pluginconf.d/versionlock.list
  local repo_dir="${project_root}/packaging/rpm/repos/${platform}"
  cp -f "$repo_dir/public/"*.repo /etc/yum.repos.d/
  if [[ "$use_internal_repos" == true ]]; then
    cp -f "$repo_dir/internal/"*.repo /etc/yum.repos.d/
  fi

  local dnf_cache_dir="${DNF_CACHE_DIR:-/var/cache/dnf}"
  mkdir -p "$dnf_cache_dir"
  with_transfer_status dnf builddep --nogpgcheck -y \
    --setopt="cachedir=${dnf_cache_dir}" \
    --setopt=keepcache=1 \
    --setopt=max_parallel_downloads=8 \
    --setopt=metadata_expire=24h \
    "$srpm_dir"/*
}

install_build_dependencies() {
  local package_dir="$1"
  case "$package_format" in
    rpm) install_rpm_build_dependencies "$package_dir" ;;
    deb)
      # Older versions can remain in the output directory with incompatible dependency pins.
      local source_package="$package_dir/cta_${cta_version}.dsc"
      [[ -f "$source_package" ]] || die "Debian source package $source_package does not exist."
      with_transfer_status apt-get update
      with_transfer_status apt-get build-dep -y --no-install-recommends "$source_package"
      ;;
    *) die "No dependency installer is implemented for package format $package_format." ;;
  esac
}

SECONDS=0
cd "$project_root"
detect_package_backend
log_task "Building CTA ${cta_version}"
build_dir="${build_root}/${platform}"
prepare_build_directory

case "$command" in
  source)
    configure_build source
    build_source_packages
    ;;
  binary)
    if [[ "$install_source_packages" == true ]]; then
      install_build_dependencies "$source_package_dir"
    fi
    if [[ "$skip_cmake" == false ]]; then
      configure_build binary
    else
      [[ -f "$build_dir/CMakeCache.txt" ]] \
        || die "Cannot skip CMake: $build_dir/CMakeCache.txt does not exist."
      grep -qx 'CTA_BUILD_MODE:STRING=binary-package' "$build_dir/CMakeCache.txt" \
        || die "Cannot skip CMake: configure this directory in binary-package mode first."
      log_warn "Skipping CMake configuration."
    fi
    build_binary_packages
    if [[ -n "$sbom_path" ]]; then
      build_rust_sbom "$sbom_path"
    fi
    ;;
  deps)
    configure_build source
    build_source_packages
    install_build_dependencies "$(generated_source_package_dir)"
    ;;
  all)
    configure_build source
    build_source_packages
    if [[ "$skip_dependency_install" == false ]]; then
      install_build_dependencies "$(generated_source_package_dir)"
    else
      log_warn "Skipping source-package dependency installation."
    fi
    configure_build binary
    build_binary_packages
    if [[ -n "$sbom_path" ]]; then
      build_rust_sbom "$sbom_path"
    fi
    ;;
esac

echo
log_success "Completed CTA ${command} package build in ${SECONDS} seconds."
