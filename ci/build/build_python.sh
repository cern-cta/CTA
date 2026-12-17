#!/bin/bash
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../utils/log_utils.sh"

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

usage() {
  echo "Usage: $0 [--cta-version <source version>]"
  echo "Build the Python artifact bundle in build/python."
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help) usage; exit 0 ;;
    --cta-version)
      [[ $# -ge 2 && -n "$2" ]] || die_usage "--cta-version requires a value"
      export CTA_VERSION_BASE="$2"
      shift 2
      ;;
    *) die_usage "Unknown argument: $1" ;;
  esac
done

build_root="build/python"

SECONDS=0
log_task "Building CTA Python packages"

# Remove stale artifacts with the first build, before exporting runtime dependencies.
# Only a wheel for cta-sdk: a source archive cannot have the Rust workspace its native module is built from.
uv build --package cta-sdk \
         --wheel \
         --clear \
         --out-dir "${build_root}"

# uv builds each of the other wheels from its source archive, checking generated-file inclusion.
for package in cta-common cta-tapeserver-sdk cta-cli cta-tas; do
  uv build --package "${package}" \
           --out-dir "${build_root}"
done

uv export --locked \
          --all-packages \
          --all-extras \
          --no-default-groups \
          --no-emit-workspace \
          --no-header \
          --no-annotate \
          --output-file "${build_root}"/requirements.txt > /dev/null

cp .python-version "${build_root}/.python-version"

echo
log_success "Completed CTA Python package build in ${SECONDS} seconds."
