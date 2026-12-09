#!/bin/bash
# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../utils/log_utils.sh"

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

usage() {
  echo "Usage: $0 [--cta-version <source version>]"
  echo "Build the Python artifact bundle in build/python (requires uv and initialized protobuf sources)."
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

# Build wheels from source archives and remove stale artifacts before exporting runtime dependencies.
uv build --all-packages \
         --clear \
         --out-dir "${build_root}"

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
